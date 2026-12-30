using System.IO.Compression;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Ipc;
using static Seseragi.Files.Tests.Json.JsonWriterOracleTests;

namespace Seseragi.Files.Tests.Csv;

public class CsvWriterTests
{
    private static readonly int Count = int.TryParse(Environment.GetEnvironmentVariable("CSV_WRITE_CASES"), out int n) ? n : 150;

    private static Field F(string name, IArrowType type) => new(name, type, true);

    private static (Schema Schema, List<RecordBatch> Batches) Written()
    {
        using IpcFile file = IpcFile.Open(Path.Combine(AppContext.BaseDirectory, "TestData", "csv-write", "written.arrow"));
        using IpcReader reader = file.OpenReader();
        return (reader.Schema, [.. reader.ReadBatches()]);
    }

    // ---------------------------------------------------------------- G3: bytes independent of how they are made

    [Fact]
    public void TheBytes_DoNotDependOnThreads_Pieces_TheWindow_Ownership_Batches_OrFlushes()
    {
        var (schema, whole) = Written();
        byte[] expected;
        try { expected = Encoding.UTF8.GetBytes(CsvWriter.WriteString(schema, whole)); }
        finally { whole.ForEach(b => b.Dispose()); }
        var random = new Random(20261124);
        for (int i = 0; i < Count; i++)
        {
            var (_, batches) = Written();
            try
            {
                int slice = random.Next(4) switch { 0 => 1, 1 => 3, 2 => 1000, _ => 0 };
                List<RecordBatch> parts = [.. batches.SelectMany(b => Slices(b, slice, random))];
                var options = new CsvWriteOptions
                {
                    MaxDegreeOfParallelism = random.Next(1, 9),
                    PieceBytes = random.Next(2) == 0 ? random.Next(1, 300) : random.Next(64, 1 << 20),
                    WindowPieces = random.Next(3) == 0 ? 0 : random.Next(1, 6),
                    WindowBytes = random.Next(2) == 0 ? 8L << 20 : random.Next(1, 5000), // with WindowPieces 0: windows resized per batch
                    InFlightBytes = random.Next(2) == 0 ? random.Next(1, 4000) : 256L << 20,
                    Encoding = random.Next(3) == 0 ? CsvEncoding.FromCodePage(((int[])[932, 1200, 54936, 1252])[random.Next(4)]).Lossy() : CsvEncoding.LossyUTF8,
                };
                BatchOwnership ownership = random.Next(2) == 0 ? BatchOwnership.Caller : BatchOwnership.Writer;
                using var output = new MemoryStream();
                using (CsvWriter writer = CsvWriter.Create(output, schema, options, leaveOpen: true, ownership: ownership))
                    foreach (RecordBatch part in parts)
                    {
                        writer.Write(ownership == BatchOwnership.Writer ? Owned(part) : part);
                        if (random.Next(5) == 0) writer.Flush();
                    }
                byte[] encoded = options.Encoding.Given is { } e ? Kaminari.Sazanami.Text.TextEncoder.Clone(e, replace: true).GetBytes(Encoding.UTF8.GetString(expected)) : expected;
                Assert.Equal(Convert.ToHexString(encoded), Convert.ToHexString(output.ToArray()));
            }
            finally { batches.ForEach(b => b.Dispose()); }
        }
    }

    // A batch cut into slices of `rows` (0: random lengths), rows at offsets in every array.
    private static IEnumerable<RecordBatch> Slices(RecordBatch batch, int rows, Random random)
    {
        for (int start = 0; start < batch.Length;)
        {
            int length = Math.Min(rows > 0 ? rows : random.Next(1, 8), batch.Length - start);
            yield return batch.Slice(start, length);
            start += length;
        }
    }

    // A batch of its own, its buffers copied to managed memory (the writer disposes what it owns).
    private static RecordBatch Owned(RecordBatch batch) => new(batch.Schema, [.. batch.Arrays.Select(a => ArrowArrayFactory.BuildArray(Copy(a.Data)))], batch.Length);

    private static ArrayData Copy(ArrayData data) => new(data.DataType, data.Length, data.NullCount, data.Offset,
        [.. data.Buffers.Select(b => new ArrowBuffer(b.Span.ToArray()))], [.. (data.Children ?? []).Select(Copy)], data.Dictionary is { } d ? Copy(d) : null);

    // ---------------------------------------------------------------- G2: what is written reads back

    /// <summary>
    /// Generated files read (any types the reader infers or is given), written with random options, read back with the
    /// first read's schema and the written options: the same rows.
    /// </summary>
    [Fact]
    public void WhatIsWritten_ReadsBack()
    {
        var random = new Random(20261125);
        int checkedCases = 0;
        for (int i = 0; checkedCases < Count && i < 20 * Count; i++)
        {
            var (bytes, readOptions) = CsvGenerator.Generate(random);
            List<RecordBatch> first;
            Schema schema;
            try
            {
                using CsvReader reader = CsvReader.Open(new MemoryStream(bytes), readOptions);
                schema = reader.Schema;
                first = [.. reader.ReadBatches()];
            }
            catch (Exception e) when (e is CsvFormatException or CsvValueException)
            {
                continue; // a planted error: nothing to write
            }
            try
            {
                CsvQuoteStyle style = random.Next(3) switch { 0 => CsvQuoteStyle.Always, 1 => CsvQuoteStyle.NonNumeric, _ => CsvQuoteStyle.Necessary };
                string nullValue = style == CsvQuoteStyle.Always || random.Next(3) == 0 ? "<null>" : "";
                bool comma = random.Next(3) == 0;
                string? group = random.Next(4) != 0 ? null : comma ? ((string[])[".", " ", "'"])[random.Next(3)] : ((string[])[" ", "'", ","])[random.Next(3)];
                var options = new CsvWriteOptions
                {
                    FloatScientific = random.Next(3) switch { 0 => true, 1 => false, _ => null },
                    DecimalComma = comma,
                    ThousandsSeparator = group,
                    Separator = random.Next(4) switch { 0 => ';', 1 => '\t', 2 => '|', _ => ',' },
                    Quote = random.Next(4) == 0 && group != "'" ? '\'' : '"',
                    QuoteStyle = style,
                    NullValue = nullValue,
                    LineTerminator = random.Next(2) == 0 ? "\n" : "\r\n",
                    MaxDegreeOfParallelism = random.Next(1, 5),
                    PieceBytes = random.Next(2) == 0 ? random.Next(1, 500) : 1 << 20,
                };
                using var output = new MemoryStream();
                CsvWriter.Write(output, schema, first, options);
                var back = new CsvReadOptions
                {
                    Schema = schema,
                    Separator = options.Separator,
                    Quote = options.Quote,
                    NullValues = nullValue.Length > 0 ? [nullValue] : null,
                    DecimalComma = comma,
                    ThousandsSeparator = group,
                };
                using CsvReader again = CsvReader.Open(new MemoryStream(output.ToArray()), back);
                List<RecordBatch> second = [.. again.ReadBatches()];
                try
                {
                    Assert.Equal(ArrowRender.Rows(first), ArrowRender.Rows(second));
                }
                catch (Exception e)
                {
                    throw new Xunit.Sdk.XunitException($"Case {i} ({options.QuoteStyle}, separator '{options.Separator}', quote '{options.Quote}', null '{nullValue}', "
                        + $"scientific {options.FloatScientific}, comma {comma}, group '{group}'):\n"
                        + Encoding.UTF8.GetString(output.ToArray())[..Math.Min(2000, (int)output.Length)] + "\n" + e.Message);
                }
                finally { second.ForEach(b => b.Dispose()); }
                checkedCases++;
            }
            finally { first.ForEach(b => b.Dispose()); }
        }
        Assert.Equal(Count, checkedCases);
    }

    // ---------------------------------------------------------------- outputs, compression, the header

    [Fact]
    public void Outputs_TextWriters_Strings_Files_AndBufferWriters_HoldTheSameText()
    {
        var (schema, batches) = Written();
        try
        {
            string text = CsvWriter.WriteString(schema, batches);
            using var stringWriter = new StringWriter();
            CsvWriter.Write(stringWriter, schema, batches);
            Assert.Equal(text, stringWriter.ToString());
            var buffer = new System.Buffers.ArrayBufferWriter<byte>();
            CsvWriter.Write(buffer, schema, batches);
            Assert.Equal(text, Encoding.UTF8.GetString(buffer.WrittenSpan));
            string path = Path.Combine(Path.GetTempPath(), $"csv-writer-{Guid.NewGuid():N}.csv");
            try
            {
                CsvWriter.Write(path, schema, batches);
                Assert.Equal(text, File.ReadAllText(path, new UTF8Encoding(false)));
            }
            finally { File.Delete(path); }
        }
        finally { batches.ForEach(b => b.Dispose()); }
    }

    [Theory]
    [InlineData("gzip")]
    [InlineData("zstd")]
    public void CompressedOutput_DecompressesToTheText(string compression)
    {
        var (schema, batches) = Written();
        try
        {
            string text = CsvWriter.WriteString(schema, batches);
            foreach (bool rows in (bool[])[true, false])
            {
                using var output = new MemoryStream();
                CsvWriter.Write(output, schema, rows ? batches : [], new CsvWriteOptions { Compression = compression == "gzip" ? Compression.Gzip() : Compression.Zstd(), PieceBytes = 200, MaxDegreeOfParallelism = 3 });
                using Stream unpacked = compression == "gzip"
                    ? new GZipStream(new MemoryStream(output.ToArray()), CompressionMode.Decompress)
                    : new ZstdSharp.DecompressionStream(new MemoryStream(output.ToArray()));
                using var plain = new MemoryStream();
                unpacked.CopyTo(plain);
                string expected = rows ? text : text[..(text.IndexOf('\n', text.IndexOf("é\"", StringComparison.Ordinal)) + 1)];
                Assert.Equal(expected, Encoding.UTF8.GetString(plain.ToArray()));
            }
        }
        finally { batches.ForEach(b => b.Dispose()); }
    }

    [Fact]
    public void NoRows_NoHeader_IsNothing_ButABom_IsWritten()
    {
        var schema = new Schema([F("a", Int64Type.Default)], null);
        Assert.Equal("a\n", CsvWriter.WriteString(schema, []));
        Assert.Equal("", CsvWriter.WriteString(schema, [], new CsvWriteOptions { IncludeHeader = false }));
        using var output = new MemoryStream();
        CsvWriter.Write(output, schema, [], new CsvWriteOptions { IncludeHeader = false, IncludeBom = true });
        Assert.Equal([0xEF, 0xBB, 0xBF], output.ToArray());
    }

    // ---------------------------------------------------------------- values the reference engine does not write

    [Fact]
    public void Durations_AreWrittenInIso8601()
    {
        var schema = new Schema([F("d", DurationType.Millisecond)], null);
        long[] values = [0, 1500, -90_000, 1, 86_400_000];
        using var batch = new RecordBatch(schema, [new DurationArray(new ArrayData(schema.FieldsList[0].DataType, values.Length, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(values.SelectMany(BitConverter.GetBytes).ToArray())]))], values.Length);
        Assert.Equal("d\nP0D\nPT1.5S\n-PT90S\nPT0.001S\nPT86400S\n", CsvWriter.WriteString(schema, [batch]));
    }

    [Fact]
    public void TheWidestDurations_ReadBack()
    {
        var schema = new Schema([F("d", DurationType.Second)], null);
        long[] values = [long.MaxValue, long.MinValue, -1];
        using var batch = new RecordBatch(schema, [new DurationArray(new ArrayData(schema.FieldsList[0].DataType, values.Length, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(values.SelectMany(BitConverter.GetBytes).ToArray())]))], values.Length);
        string text = CsvWriter.WriteString(schema, [batch]);
        Assert.Equal("d\nPT9223372036854775807S\n-PT9223372036854775808S\n-PT1S\n", text);
        using CsvReader reader = CsvReader.Open(new MemoryStream(Encoding.UTF8.GetBytes(text)), new CsvReadOptions { Schema = schema });
        List<RecordBatch> back = [.. reader.ReadBatches()];
        try { Assert.Equal(ArrowRender.Rows([batch]), ArrowRender.Rows(back)); }
        finally { back.ForEach(b => b.Dispose()); }
    }

    // ---------------------------------------------------------------- numbers: deviations from the reference engine, groups

    private static RecordBatch Numbers(out Schema schema, double?[] doubles, float?[]? floats = null, long?[]? longs = null, (int Scale, long?[] Unscaled)? decimals = null)
    {
        List<Field> fields = [F("d", DoubleType.Default)];
        var first = new DoubleArray.Builder();
        foreach (double? v in doubles) { if (v is { } x) first.Append(x); else first.AppendNull(); }
        List<IArrowArray> arrays = [first.Build()];
        if (floats is not null)
        {
            fields.Add(F("f", FloatType.Default));
            var b = new FloatArray.Builder();
            foreach (float? v in floats) { if (v is { } x) b.Append(x); else b.AppendNull(); }
            arrays.Add(b.Build());
        }
        if (longs is not null)
        {
            fields.Add(F("i", Int64Type.Default));
            var b = new Int64Array.Builder();
            foreach (long? v in longs) { if (v is { } x) b.Append(x); else b.AppendNull(); }
            arrays.Add(b.Build());
        }
        if (decimals is { } dec)
        {
            var type = new Decimal128Type(18, dec.Scale);
            fields.Add(F("m", type));
            var b = new Decimal128Array.Builder(type);
            foreach (long? v in dec.Unscaled) { if (v is { } x) b.Append((decimal)x / (decimal)Math.Pow(10, dec.Scale)); else b.AppendNull(); }
            arrays.Add(b.Build());
        }
        schema = new Schema(fields, null);
        return new RecordBatch(schema, arrays, doubles.Length);
    }

    /// <summary>Rule 8 (a): with the decimal comma and the separator ',', a null float or decimal is the null value (the reference engine writes "").</summary>
    [Fact]
    public void DecimalComma_NullsAreTheNullValue()
    {
        using RecordBatch batch = Numbers(out Schema schema, [1.5, null], decimals: (2, [-150, null]));
        Assert.Equal("d,m\n\"1,5\",\"-1,50\"\n,\n", CsvWriter.WriteString(schema, [batch], new CsvWriteOptions { DecimalComma = true }));
        Assert.Equal("d,m\n\"1,5\",\"-1,50\"\nNA,NA\n", CsvWriter.WriteString(schema, [batch], new CsvWriteOptions { DecimalComma = true, NullValue = "NA" }));
    }

    /// <summary>Rule 8 (b): floats in decimal notation from their own shortest digits (the reference engine goes through the double).</summary>
    [Fact]
    public void Floats_InDecimalNotation_HaveTheirOwnDigits()
    {
        using RecordBatch batch = Numbers(out Schema schema, [0.1, 1e20, 464749.125], floats: [0.1f, 1e20f, 464749.125f]);
        Assert.Equal("d,f\n0.1,0.1\n100000000000000000000,100000000000000000000\n464749.125,464749.13\n",
            CsvWriter.WriteString(schema, [batch], new CsvWriteOptions { FloatScientific = false }));
    }

    /// <summary>Rule 8 (d): the decimal comma with scientific notation writes each value alone (the reference engine repeats earlier ones).</summary>
    [Fact]
    public void DecimalComma_WithScientificNotation_WritesEachValueAlone()
    {
        using RecordBatch batch = Numbers(out Schema schema, [0.1 + 0.2, 1.0 / 3, 1.5e20, -0.0, null]);
        Assert.Equal("d\n3,0000000000000004e-1\n3,333333333333333e-1\n1,5e20\n-0e0\n\n",
            CsvWriter.WriteString(schema, [batch], new CsvWriteOptions { DecimalComma = true, FloatScientific = true, Separator = ';' }));
    }

    [Theory]
    [InlineData(".", true, ';', "d;i;m\n-1.234.567,25;-1.234.567;1.234.567,89\n999,5;999;0,01\n1,5e+16;1.000;-1.000,00\nNaN;-100;\n")]
    [InlineData(" ", true, ';', "d;i;m\n-1 234 567,25;-1 234 567;1 234 567,89\n999,5;999;0,01\n1,5e+16;1 000;-1 000,00\nNaN;-100;\n")]
    [InlineData("\u00A0", false, ',', "d,i,m\n-1\u00A0234\u00A0567.25,-1\u00A0234\u00A0567,1\u00A0234\u00A0567.89\n999.5,999,0.01\n1.5e+16,1\u00A0000,-1\u00A0000.00\nNaN,-100,\n")]
    [InlineData("'", false, ',', "d,i,m\n-1'234'567.25,-1'234'567,1'234'567.89\n999.5,999,0.01\n1.5e+16,1'000,-1'000.00\nNaN,-100,\n")]
    [InlineData(",", false, ',', "d,i,m\n\"-1,234,567.25\",\"-1,234,567\",\"1,234,567.89\"\n\"999.5\",\"999\",\"0.01\"\n\"1.5e+16\",\"1,000\",\"-1,000.00\"\n\"NaN\",\"-100\",\n")]
    public void ThousandsSeparators_GroupTheIntegerDigits_AndQuoteWhenTheyAreTheSeparator(string group, bool comma, char separator, string expected)
    {
        using RecordBatch batch = Numbers(out Schema schema, [-1234567.25, 999.5, 1.5e16, double.NaN], longs: [-1234567, 999, 1000, -100],
            decimals: (2, [123456789, 1, -100000, null]));
        var options = new CsvWriteOptions { ThousandsSeparator = group, DecimalComma = comma, Separator = separator };
        string text = CsvWriter.WriteString(schema, [batch], options);
        Assert.Equal(expected, text);
        // It reads back with the same options.
        using CsvReader reader = CsvReader.Open(new MemoryStream(Encoding.UTF8.GetBytes(text)), new CsvReadOptions
        {
            Schema = schema, Separator = separator, DecimalComma = comma, ThousandsSeparator = group,
        });
        List<RecordBatch> back = [.. reader.ReadBatches()];
        try { Assert.Equal(ArrowRender.Rows([batch]), ArrowRender.Rows(back)); }
        finally { back.ForEach(b => b.Dispose()); }
    }

    /// <summary>Integers of every length grouped as .NET groups them (N0 with the same group text).</summary>
    [Fact]
    public void Groups_FallEveryThreeDigits_WhateverTheLength()
    {
        long[] values = [0, 1, -12, 123, -1234, 12345, 123456, -1234567, 12345678, 123456789, -1234567890, long.MaxValue, long.MinValue];
        var schema = new Schema([F("i", Int64Type.Default)], null);
        var builder = new Int64Array.Builder();
        foreach (long v in values) builder.Append(v);
        using var batch = new RecordBatch(schema, [builder.Build()], values.Length);
        foreach (string group in (string[])["'", "\u202F", "::"])
        {
            var format = new System.Globalization.NumberFormatInfo { NumberGroupSeparator = group, NegativeSign = "-" };
            string expected = "i\n" + string.Concat(values.Select(v => v.ToString("N0", format) + "\n"));
            Assert.Equal(expected, CsvWriter.WriteString(schema, [batch], new CsvWriteOptions { ThousandsSeparator = group }));
        }
    }

    [Fact]
    public void NumberOptionsOutOfRange_AreRefused()
    {
        var schema = new Schema([F("a", Int64Type.Default)], null);
        foreach (CsvWriteOptions options in (CsvWriteOptions[])[new() { FloatPrecision = -1 }, new() { ThousandsSeparator = "" },
            new() { ThousandsSeparator = "1" }, new() { ThousandsSeparator = "." }, new() { ThousandsSeparator = ",", DecimalComma = true },
            new() { ThousandsSeparator = "\n" }, new() { ThousandsSeparator = "'", Quote = '\'' }])
            Assert.ThrowsAny<ArgumentException>(() => CsvWriter.Create(new MemoryStream(), schema, options));
    }

    // ---------------------------------------------------------------- refusals

    [Fact]
    public void ColumnsCsvCannotHold_AreRefusedAtCreate_NamingTheColumn()
    {
        foreach ((IArrowType type, string words) in ((IArrowType, string)[])[
            (BinaryType.Default, "binary"), (new ListType(Int32Type.Default), "nested"), (new StructType([F("x", Int32Type.Default)]), "nested"),
            (new FixedSizeListType(F("i", Int8Type.Default), 2), "nested"), (new TimestampType(TimeUnit.Second, "Not/AZone"), "time zone")])
        {
            var e = Assert.Throws<NotSupportedException>(() => CsvWriter.Create(new MemoryStream(), new Schema([F("col", type)], null)));
            Assert.Contains("'col'", e.Message);
            Assert.Contains(words, e.Message);
        }
    }

    [Fact]
    public void OptionsOutOfRange_AreRefused()
    {
        var schema = new Schema([F("a", Int64Type.Default)], null);
        foreach (CsvWriteOptions options in (CsvWriteOptions[])[new() { Separator = 'é' }, new() { Separator = '\n' }, new() { Quote = ',' },
            new() { Quote = '\r' }, new() { MaxDegreeOfParallelism = 0 }, new() { FloatPrecision = -1 }])
            Assert.ThrowsAny<ArgumentException>(() => CsvWriter.Create(new MemoryStream(), schema, options));
        Assert.Throws<ArgumentException>(() => CsvWriter.Create(new StringWriter(), schema, new CsvWriteOptions { Compression = Compression.Zstd() }));
    }

    /// <summary>A file with no compression said is compressed as its name ends; one said wins, whatever the name.</summary>
    [Theory]
    [InlineData("a.csv", null, "text")]
    [InlineData("a.csv.gz", null, "gzip")]
    [InlineData("a.csv.GZ", null, "gzip")]
    [InlineData("a.csv.zst", null, "zstd")]
    [InlineData("a.csv.gz", "none", "text")]
    [InlineData("a.csv.gz", "zstd", "zstd")]
    [InlineData("a.csv", "gzip", "gzip")]
    public void AFile_IsCompressedAsItsNameEnds_UnlessTheOptionsSay(string name, string? said, string written)
    {
        string directory = Directory.CreateTempSubdirectory("csv-names").FullName;
        try
        {
            string path = Path.Combine(directory, name);
            var schema = new Schema([F("a", Int64Type.Default)], null);
            ITextCompression? compression = said switch { "none" => Compression.None, "gzip" => Compression.Gzip(), "zstd" => Compression.Zstd(), _ => null };
            CsvWriter.Write(path, schema, [], new CsvWriteOptions { Compression = compression });
            byte[] bytes = File.ReadAllBytes(path);
            Assert.Equal(written, bytes switch { [0x1F, 0x8B, ..] => "gzip", [0x28, 0xB5, 0x2F, 0xFD, ..] => "zstd", _ => "text" });
            using CsvReader reader = CsvReader.Open(path);
            Assert.Equal("a", Assert.Single(reader.Schema.FieldsList).Name);
        }
        finally { Directory.Delete(directory, recursive: true); }
    }

    /// <summary>
    /// MaxDegreeOfParallelism caps the pieces encoded at once in all, owned batches on their way side by side included;
    /// the bytes stay the same.
    /// </summary>
    [Fact]
    public void MaxDegreeOfParallelism_CapsThePiecesEncodedAtOnce_AcrossBatches()
    {
        var random = new Random(3);
        double?[][] parts = [.. Enumerable.Range(0, 24).Select(_ => (double?[])[.. Enumerable.Range(0, 20_000).Select(_ => (double?)(random.NextDouble() * 1000))])];
        using RecordBatch head = Numbers(out Schema schema, parts[0]);
        byte[]? expected = null;
        foreach (int threads in (int[])[1, 2, 3, 5])
            foreach (BatchOwnership ownership in (BatchOwnership[])[BatchOwnership.Writer, BatchOwnership.Caller])
            {
                using var output = new MemoryStream();
                var writer = CsvWriter.Create(output, schema, new CsvWriteOptions
                {
                    MaxDegreeOfParallelism = threads, PieceBytes = 4096, WindowPieces = 256,
                }, ownership: ownership);
                foreach (double?[] part in parts) writer.Write(Numbers(out _, part)); // the writer disposes what it owns
                writer.Complete();
                Assert.InRange(writer.PeakEncoding, 1, threads);
                writer.Dispose();
                expected ??= output.ToArray();
                Assert.Equal(expected, output.ToArray());
            }
    }

    /// <summary>
    /// A writer called both ways (blocking calls write their pieces as work items in order, asynchronous ones by a chain
    /// of tasks) writes the bytes a writer called one way writes: each way's pieces are written before the other's.
    /// </summary>
    [Theory]
    [InlineData(BatchOwnership.Writer, 0)]
    [InlineData(BatchOwnership.Writer, 1)]
    [InlineData(BatchOwnership.Caller, 0)]
    [InlineData(BatchOwnership.Caller, 1)]
    public async Task CallsBothWays_WriteTheBytesOfCallsOneWay(BatchOwnership ownership, int firstAsync)
    {
        var random = new Random(11);
        double?[][] parts = [.. Enumerable.Range(0, 10).Select(i => (double?[])[.. Enumerable.Range(0, i % 3 == 2 ? 30 : 20_000).Select(_ => (double?)(random.NextDouble() * 1000))])];
        using RecordBatch head = Numbers(out Schema schema, parts[0]);
        var options = new CsvWriteOptions { MaxDegreeOfParallelism = 4, PieceBytes = 4096, WindowPieces = 8 };
        using var one = new MemoryStream();
        using (CsvWriter writer = CsvWriter.Create(one, schema, options, leaveOpen: true, ownership: ownership))
        {
            foreach (double?[] part in parts) await Write(writer, part, async: false); // blocking calls (complete when they return)
            writer.Complete();
        }
        using var both = new MemoryStream();
        using (CsvWriter writer = CsvWriter.Create(both, schema, options, leaveOpen: true, ownership: ownership))
        {
            for (int i = 0; i < parts.Length; i++) await Write(writer, parts[i], async: (i + firstAsync) % 2 == 1);
            if (firstAsync == 1) await writer.CompleteAsync();
            else writer.Complete();
        }
        Assert.Equal(one.ToArray(), both.ToArray());

        async Task Write(CsvWriter writer, double?[] part, bool async)
        {
            RecordBatch batch = Numbers(out _, part);
            try
            {
                if (async) await writer.WriteAsync(batch);
                else writer.Write(batch);
            }
            finally
            {
                if (ownership == BatchOwnership.Caller) batch.Dispose();
            }
        }
    }

    /// <summary>
    /// A token cancelled before an asynchronous write refuses that call (a batch the writer owns is let go): its rows are
    /// not written, and the writer goes on (CSV and JSON share the row writer).
    /// </summary>
    [Theory]
    [InlineData(BatchOwnership.Caller, false)]
    [InlineData(BatchOwnership.Writer, false)]
    [InlineData(BatchOwnership.Caller, true)]
    public async Task ACancelledToken_RefusesItsWrite_TheWriterGoesOn(BatchOwnership ownership, bool json)
    {
        using RecordBatch first = Numbers(out Schema schema, [1.5, 2.5]);
        using var output = new MemoryStream();
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        if (json)
        {
            using var writer = Kaminari.Seseragi.Files.Json.JsonWriter.Create(output, schema, leaveOpen: true);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await writer.WriteAsync(first, cancelled.Token));
            await writer.WriteAsync(first);
            await writer.CompleteAsync();
        }
        else
        {
            using var writer = CsvWriter.Create(output, schema, leaveOpen: true, ownership: ownership);
            RecordBatch refused = ownership == BatchOwnership.Writer ? Numbers(out _, [9.5]) : first;
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await writer.WriteAsync(refused, cancelled.Token));
            await writer.WriteAsync(ownership == BatchOwnership.Writer ? Numbers(out _, [1.5, 2.5]) : first);
            await writer.CompleteAsync();
        }
        string text = Encoding.UTF8.GetString(output.ToArray());
        Assert.Equal(json ? "{\"d\":1.5}\n{\"d\":2.5}\n" : "d\n1.5\n2.5\n", text);
    }

    /// <summary>
    /// Writers sharing a budget of threads (a dataset's files side by side): alone or written at once from two threads,
    /// their callers and helpers never encode on more than the budget's threads; the bytes are a one-thread writer's.
    /// </summary>
    [Fact]
    public void WritersSharingABudget_NeverEncodeOnMoreThreads()
    {
        var random = new Random(5);
        double?[][] parts = [.. Enumerable.Range(0, 12).Select(_ => (double?[])[.. Enumerable.Range(0, 20_000).Select(_ => (double?)(random.NextDouble() * 1000))])];
        using RecordBatch head = Numbers(out Schema schema, parts[0]);
        var options = new CsvWriteOptions { MaxDegreeOfParallelism = 4, PieceBytes = 4096, WindowPieces = 256 };
        byte[] expected;
        using (var one = new MemoryStream())
        {
            using (CsvWriter writer = CsvWriter.Create(one, schema, options with { MaxDegreeOfParallelism = 1 }, leaveOpen: true))
            {
                foreach (double?[] part in parts) using (RecordBatch batch = Numbers(out _, part)) writer.Write(batch);
                writer.Complete();
            }
            expected = one.ToArray();
        }

        // Alone: never more than the threads. (That helpers take the threads free shows only on a quiet pool: on a busy
        // one none may start, helpers being help: Polars.Config.Tests' WriterBudgetTests, among serial tests.)
        for (int attempt = 0; attempt < 3; attempt++)
        {
            var budget = new Kaminari.Seseragi.Files.IO.Writing.EncodeBudget(4);
            using var output = new MemoryStream();
            using CsvWriter writer = CsvWriter.Create(output, schema, options with { Budget = budget });
            foreach (double?[] part in parts) using (RecordBatch batch = Numbers(out _, part)) writer.Write(batch);
            writer.Complete();
            Assert.InRange(writer.PeakEncoding, 1, 4);
            Assert.Equal(expected, output.ToArray());
        }

        // Two at once: never more than the budget's threads in all.
        for (int attempt = 0; attempt < 3; attempt++)
        {
            var shared = new Kaminari.Seseragi.Files.IO.Writing.EncodeBudget(4);
            var outputs = new MemoryStream[2];
            Parallel.For(0, 2, i =>
            {
                outputs[i] = new MemoryStream();
                using CsvWriter writer = CsvWriter.Create(outputs[i], schema, options with { Budget = shared }, leaveOpen: true);
                foreach (double?[] part in parts) using (RecordBatch batch = Numbers(out _, part)) writer.Write(batch);
                writer.Complete();
            });
            Assert.InRange(shared.Peak, 1, 4);
            Assert.InRange(shared.PeakEncoding, 1, 4); // counted where rows are encoded, whoever holds a thread
            Assert.All(outputs, o => Assert.Equal(expected, o.ToArray()));
        }
    }

    /// <summary>
    /// The window counted in bytes: an output that takes nothing holds a caller's batch of 24 pieces once its pieces in
    /// flight reach the window's bytes (made 2 × threads = 8 pieces here, not the 32 its pieces' count allows), and the
    /// batch goes on once the output takes bytes again.
    /// </summary>
    [Fact]
    public async Task TheWindowInBytes_HoldsTheWriter_WhenTheOutputTakesNothing()
    {
        var schema = new Schema([F("s", StringType.Default)], null);
        var builder = new StringArray.Builder();
        for (int r = 0; r < 120; r++) builder.Append($"row {r}");
        using var batch = new RecordBatch(schema, [builder.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], 120);
        // No header: nothing written before the batch (a header handed to a held output would hold the caller itself).
        var options = new CsvWriteOptions { IncludeHeader = false, PieceBytes = 100, MaxDegreeOfParallelism = 4, WindowBytes = 100 };
        string expected = CsvWriter.WriteString(schema, [batch], options);
        using var output = new HeldStream();
        var writer = CsvWriter.Create(output, schema, options);
        // A thread of its own: a loaded pool may start a task late (the caller encodes its pieces itself regardless).
        Task write = Task.Factory.StartNew(() => writer.Write(batch), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        try
        {
            var waited = System.Diagnostics.Stopwatch.StartNew();
            while (writer.PiecesEncoded < 8 && waited.Elapsed < TimeSpan.FromSeconds(20)) await Task.Delay(10);
            await Task.Delay(300); // none comes past the window
            Assert.False(write.IsCompleted);
            Assert.Equal(8, writer.PiecesEncoded); // the window's pieces, and no more
        }
        finally
        {
            output.Release(); // a failure above still lets the writer end, its pieces freed
        }
        await write;
        writer.Dispose();
        Assert.Equal(expected, Encoding.UTF8.GetString(output.ToArray()));
    }

    /// <summary>
    /// The first failure in order is the one reported: an owned batch's pieces still on their way (its bad row at 1500,
    /// past a held first piece) and a one-piece batch after it that fails at once on the caller's thread (row 2000).
    /// </summary>
    [Fact]
    public async Task AFailureOfAnOwnedBatchOnItsWay_ComesBeforeOneOfARowEncodedAfterIt()
    {
        var schema = new Schema([F("s", StringType.Default)], null);
        RecordBatch Rows(int count, int bad)
        {
            var builder = new StringArray.Builder();
            for (int r = 0; r < count; r++) builder.Append(r == bad ? "ア" : $"row {r}");
            return new RecordBatch(schema, [builder.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], count);
        }
        using var output = new HeldStream();
        var writer = CsvWriter.Create(output, schema, new CsvWriteOptions
        {
            Encoding = 1252, IncludeHeader = false, MaxDegreeOfParallelism = 4, PieceBytes = 100,
        }, ownership: BatchOwnership.Writer);
        writer.Write(Rows(2000, 1500)); // owned: its pieces are encoded and written behind
        Task late = Task.Run(() => writer.Write(Rows(1, 0)));
        await Task.Delay(300);
        output.Release();
        var e = await Assert.ThrowsAsync<CsvWriteException>(() => late);
        Assert.Equal(1501, e.Row);
        writer.Dispose();
    }

    /// <summary>
    /// With an encoding, a value refused at a row (a time past the day) does not hide a character the encoding cannot
    /// write at an earlier row of the same piece: the earlier one is reported, whatever the pieces.
    /// </summary>
    [Fact]
    public void WithAnEncoding_AnUnwritableCharacter_ComesBeforeALaterRefusedValue()
    {
        var schema = new Schema([F("s", StringType.Default), F("t", new Time64Type(TimeUnit.Nanosecond))], null);
        var s = new StringArray.Builder();
        var t = new Time64Array.Builder(new Time64Type(TimeUnit.Nanosecond));
        for (int r = 0; r < 50; r++)
        {
            s.Append(r == 1 ? "ア" : $"row {r}");
            t.Append(r == 40 ? 86_400_000_000_000L : r);
        }
        using var batch = new RecordBatch(schema, [s.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance), t.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], 50);
        foreach (int pieceBytes in (int[])[1 << 20, 15, 1])
        {
            var e = Assert.Throws<CsvWriteException>(() => CsvWriter.Write(new MemoryStream(), schema, [batch], new CsvWriteOptions
            {
                Encoding = 1252, PieceBytes = pieceBytes, MaxDegreeOfParallelism = 1,
            }));
            Assert.Equal((2L, "s"), (e.Row, e.Column));
        }
    }

    /// <summary>A GUID of the wrong length fails at its row in the whole output (the second batch's second row is row 4).</summary>
    [Fact]
    public void AGuidOfTheWrongLength_FailsAtItsRowInTheWholeOutput()
    {
        var schema = new Schema([new Field("g", BinaryViewType.Default, true, new Dictionary<string, string> { ["kaminari.csv.guid"] = "" })], null);
        byte[] good = Guid.NewGuid().ToByteArray();
        RecordBatch Batch(byte[][] values)
        {
            var b = new BinaryViewArray.Builder();
            foreach (byte[] v in values) b.Append(v);
            return new RecordBatch(schema, [b.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], values.Length);
        }
        using RecordBatch first = Batch([good, good, good]), second = Batch([good, new byte[15]]);
        var e = Assert.Throws<CsvWriteException>(() => CsvWriter.WriteString(schema, [first, second]));
        Assert.Equal("Row 5: Column 'g': a GUID of 15 bytes (GUIDs have 16).", e.Message);
        Assert.Equal(("g", 5L), (e.Column, e.Row));
    }

    // A stream whose writes wait until released.
    private sealed class HeldStream : MemoryStream
    {
        private readonly ManualResetEventSlim _released = new();

        public void Release() => _released.Set();

        public override void Write(ReadOnlySpan<byte> buffer) => Write(buffer.ToArray(), 0, buffer.Length);

        public override void Write(byte[] buffer, int offset, int count)
        {
            _released.Wait();
            base.Write(buffer, offset, count);
        }
    }

    /// <summary>
    /// String views (inline up to 12 bytes: the vector path) write the bytes plain strings write, whatever the style,
    /// separator, quote, slice offset: random short and long strings with separators, quotes, line ends, empties, nulls.
    /// </summary>
    [Fact]
    public void StringViews_WriteWhatStringsWrite()
    {
        var random = new Random(41);
        string[] pieces = ["a", "b", "é", "日本", ",", ";", "\t", "|", "\"", "'", "\r", "\n", " ", "x1", "0"];
        for (int round = 0; round < 300; round++)
        {
            int rows = random.Next(1, 200);
            var plain = new StringArray.Builder();
            var views = new StringViewArray.Builder();
            for (int r = 0; r < rows; r++)
            {
                if (random.Next(10) == 0)
                {
                    plain.AppendNull();
                    views.AppendNull();
                    continue;
                }
                int length = random.Next(4) == 0 ? random.Next(10, 30) : random.Next(0, 14);
                var text = new StringBuilder();
                while (Encoding.UTF8.GetByteCount(text.ToString()) < length) text.Append(pieces[random.Next(random.Next(3) == 0 ? pieces.Length : 2)]);
                plain.Append(text.ToString());
                views.Append(text.ToString());
            }
            int offset = random.Next(0, rows);
            int count = random.Next(0, rows - offset + 1);
            var options = new CsvWriteOptions
            {
                Separator = ",;\t|"[random.Next(4)], Quote = random.Next(2) == 0 ? '"' : '\'',
                QuoteStyle = (CsvQuoteStyle)random.Next(4), NullValue = random.Next(2) == 0 ? "" : "NA", PieceBytes = random.Next(1, 400),
            };
            using var a = new RecordBatch(new Schema([F("s", StringType.Default)], null), [plain.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], rows);
            using var b = new RecordBatch(new Schema([F("s", StringViewType.Default)], null), [views.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], rows);
            string expected = CsvWriter.WriteString(a.Schema, [a.Slice(offset, count)], options);
            Assert.Equal(expected, CsvWriter.WriteString(b.Schema, [b.Slice(offset, count)], options));
        }
    }

    /// <summary>
    /// Buffers in native memory are read at their address, not pinned: a value buffer that starts inside its memory
    /// (a slice of native memory, as zero-copy readers make) writes what the same values in managed memory write.
    /// </summary>
    [Fact]
    public unsafe void NativeBuffers_StartingInsideTheirMemory_WriteTheirOwnValues()
    {
        int[] values = [.. Enumerable.Range(0, 1000).Select(i => i * 7 - 3000)];
        var schema = new Schema([F("i", Int32Type.Default)], null);
        int* memory = (int*)System.Runtime.InteropServices.NativeMemory.Alloc((nuint)(4 * (values.Length + 2)));
        try
        {
            memory[0] = 111_111;
            memory[1] = 222_222;
            values.CopyTo(new Span<int>(memory + 2, values.Length));
            ReadOnlyMemory<byte> slice = Kaminari.Sazanami.Buffers.PointerMemory.Of((byte*)memory, 4 * (values.Length + 2))[8..];
            var native = new Int32Array(new ArrayData(Int32Type.Default, values.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(slice)]));
            var managed = new Int32Array(new ArrayData(Int32Type.Default, values.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(values.SelectMany(BitConverter.GetBytes).ToArray())]));
            string expected = CsvWriter.WriteString(schema, [new RecordBatch(schema, [managed], values.Length)]);
            Assert.Equal(expected, CsvWriter.WriteString(schema, [new RecordBatch(schema, [native], values.Length)]));
            Assert.DoesNotContain("111111", expected);
        }
        finally { System.Runtime.InteropServices.NativeMemory.Free(memory); }
    }

    [Theory]
    [InlineData("\n")]
    [InlineData("\r")]
    [InlineData(";")]
    [InlineData("\r\n")]
    [InlineData("")]
    [InlineData("<eol>")]
    public void LineTerminators_EndEveryRow_NullTextsFillEveryNull(string terminator)
    {
        var schema = new Schema([F("s", StringType.Default), F("i", Int64Type.Default)], null);
        var s = new StringArray.Builder().Append("a").AppendNull().Append("c");
        var i = new Int64Array.Builder().AppendNull().Append(2).Append(3);
        using var batch = new RecordBatch(schema, [s.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance), i.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], 3);
        foreach (string nullText in (string[])["", "N", "NULL", "<null>"])
        {
            string text = CsvWriter.WriteString(schema, [batch], new CsvWriteOptions { LineTerminator = terminator, NullValue = nullText, PieceBytes = 1 });
            Assert.Equal($"s,i{terminator}a,{nullText}{terminator}{nullText},2{terminator}c,3{terminator}", text);
        }
    }

    [Fact]
    public void StringsThatAreNotUtf8_AreWrittenAsTheyAre_InUtf8()
    {
        // Arrow strings are UTF-8 by the format's rule: not checked (as the reference engine does not).
        var schema = new Schema([F("s", StringType.Default)], null);
        using RecordBatch batch = NotUtf8(schema);
        using var output = new MemoryStream();
        CsvWriter.Write(output, schema, [batch]);
        Assert.Equal([.. "s\nok\nfine\n"u8, 0xC3, 0x28, (byte)'\n'], output.ToArray());
    }

    // Three strings, the third not UTF-8 (a lead byte, then '(').
    private static RecordBatch NotUtf8(Schema schema)
    {
        byte[] data = [.. "okfine"u8, 0xC3, 0x28];
        var strings = new StringArray(new ArrayData(StringType.Default, 3, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(((int[])[0, 2, 6, 8]).SelectMany(BitConverter.GetBytes).ToArray()), new ArrowBuffer(data)]));
        return new RecordBatch(schema, [strings], 3);
    }

    [Theory]
    [InlineData(1252, false)]
    [InlineData(1252, true)]
    [InlineData(932, true)]
    [InlineData(1200, false)]
    [InlineData(1201, false)]
    [InlineData(54936, false)]
    [InlineData(54936, true)]
    [InlineData(12000, false)]
    public void StringsThatAreNotUtf8_FailAtTheirRow_WhenEncoded_AndTheWriterCannotComplete(int codePage, bool replace)
    {
        var schema = new Schema([F("s", StringType.Default)], null);
        using RecordBatch batch = NotUtf8(schema);
        var encoding = System.Text.CodePagesEncodingProvider.Instance.GetEncoding(codePage) ?? System.Text.Encoding.GetEncoding(codePage);
        for (int i = 0; i < 100; i++)
        {
            using var output = new MemoryStream();
            var writer = CsvWriter.Create(output, schema, new CsvWriteOptions
            {
                PieceBytes = 1, MaxDegreeOfParallelism = 1 + i % 4, Encoding = CsvEncoding.Of(encoding, replace),
            });
            var e = Assert.Throws<CsvWriteException>(() => writer.Write(batch));
            Assert.Equal("Row 3: Column 's': a string that is not UTF-8 (Arrow strings must be).", e.Message);
            Assert.Equal(("s", 3L), (e.Column, e.Row));
            Assert.Throws<InvalidOperationException>(() => writer.Complete());
            writer.Dispose();
        }
    }
}
