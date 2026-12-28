using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// Files the ORC writer writes, read back by the reader: every type the writer takes (the engine's layouts: views,
/// large offsets, dictionaries, fixed sizes), nulls at every level (children of null structs and lists left out),
/// every codec, stripes cut by size, slices of batches, files without rows; the run-length encoding and the
/// dictionary judgement of strings; the file's shape (writer, calendar, versions, zone). With
/// <c>SESERAGI_ORC_WRITE_OUT</c> naming a folder, each file is also left there for the outside oracles (ORC Java,
/// pyarrow), with its rows as an Arrow IPC file.
/// </summary>
public class OrcWriterTests
{
    internal static readonly OrcCompression[] Codecs = [OrcCompression.None, OrcCompression.Zlib, OrcCompression.Snappy, OrcCompression.Zstd, OrcCompression.Lz4];

    /// <summary>The bytes of a file of <paramref name="batches"/> (and the writer's result), left for the oracles as <paramref name="name"/>.</summary>
    internal static (byte[] Bytes, OrcWriteResult Result) Write(string name, OrcWriteOptions options, params RecordBatch[] batches)
    {
        using var stream = new MemoryStream();
        OrcWriteResult result;
        using (var writer = OrcWriter.Create(stream, batches[0].Schema, options with { LeaveOpen = true }))
        {
            foreach (RecordBatch batch in batches) writer.Write(batch);
            result = writer.Complete();
        }
        byte[] bytes = stream.ToArray();
        Assert.Equal(bytes.Length, result.Length);
        if (Environment.GetEnvironmentVariable("SESERAGI_ORC_WRITE_OUT") is { Length: > 0 } folder)
        {
            Directory.CreateDirectory(folder);
            File.WriteAllBytes(Path.Combine(folder, name + ".orc"), bytes);
            // The rows written, for the oracles to compare with what they read.
            using var ipc = Kaminari.Seseragi.Files.Ipc.IpcWriter.Create(Path.Combine(folder, name + ".arrow"), batches[0].Schema);
            foreach (RecordBatch batch in batches) ipc.Write(batch);
            ipc.Complete();
        }
        return (bytes, result);
    }

    /// <summary>The rows of a file, rendered; read as <paramref name="like"/>'s columns are typed where given (as a dataset reads them).</summary>
    internal static List<string> Read(byte[] bytes, Schema? like = null)
    {
        using OrcFile file = OrcFile.Open(bytes);
        using OrcReader reader = file.OpenReader(new OrcReadOptions { Types = like?.FieldsList.ToDictionary(static f => f.Name, static f => f.DataType) });
        return ArrowRender.Rows(reader.ReadBatches());
    }

    private static IArrowArray Longs(params long?[] values) => Fixed(Int64Type.Default, values);

    [Fact]
    public void A_long_column_round_trips()
    {
        long?[] values = [.. Enumerable.Range(0, 3000).Select(static i => i % 7 == 3 ? null : (long?)(i % 100 < 50 ? i : (long)i * i * 1_000_003 - 7))];
        RecordBatch batch = Batch(("id", Longs(values), true));
        var (bytes, result) = Write("long_none", new OrcWriteOptions { Compression = OrcCompression.None }, batch);
        Assert.Equal(ArrowRender.Rows(batch), Read(bytes));
        Assert.Equal(3000, result.Rows);
        Assert.Single(result.Stripes);
        using OrcFile file = OrcFile.Open(bytes);
        Assert.Equal("0.12", file.FileVersion);
        Assert.Equal(404u, file.Footer.Writer);
        Assert.Equal(6u, file.PostScript.WriterVersion);
        Assert.Equal(1, file.Footer.Calendar);
        Assert.Equal(10_000ul, file.Footer.RowIndexStride);
        Assert.StartsWith("Kaminari.Seseragi ", file.SoftwareVersion);
        OrcColumnStatistics id = file.FileStatistics[1];
        long[] present = [.. values.Where(static v => v.HasValue).Select(static v => v!.Value)];
        Assert.Equal((ulong)present.Length, id.Values);
        Assert.True(id.HasNull);
        Assert.Equal((present.Min(), present.Max()), (id.IntMin, id.IntMax));
        Assert.Equal((ulong)3000, file.FileStatistics[0].Values);
    }

    /// <summary>A batch of every type the writer takes, nulls at every level, values at the edges.</summary>
    internal static RecordBatch Everything(int rows, int seed, bool nanosecondRange = false)
    {
        var random = new Random(seed);
        bool[] valid = [.. Enumerable.Range(0, rows).Select(i => i % 5 != 2)];
        T? Maybe<T>(int i, T value) where T : struct => valid[i] ? value : null;
        string? Text(int i) => !valid[i] ? null : (i % 6) switch
        {
            0 => "",
            1 => "héllo ✓ " + i,
            2 => new string('x', i % 40),
            3 => "日本語" + (i % 3),
            _ => "v" + random.Next(50),
        };

        var strings = new StringArray.Builder();
        var large = new LargeStringArray.Builder();
        var views = new StringViewArray.Builder();
        var binaries = new BinaryArray.Builder();
        var binaryViews = new BinaryViewArray.Builder();
        var largeBinaries = new LargeBinaryArray.Builder();
        var booleans = new BooleanArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            string? text = Text(i);
            if (text is null)
            {
                strings.AppendNull();
                large.AppendNull();
                views.AppendNull();
                binaries.AppendNull();
                binaryViews.AppendNull();
                largeBinaries.AppendNull();
                booleans.AppendNull();
            }
            else
            {
                strings.Append(text);
                large.Append(text + "L");
                views.Append(text + " a view longer than twelve bytes");
                binaries.Append([.. System.Text.Encoding.UTF8.GetBytes(text), (byte)i]);
                binaryViews.Append([(byte)i, .. System.Text.Encoding.UTF8.GetBytes(text + " in a binary view")]);
                largeBinaries.Append([(byte)(i >> 8), (byte)i]);
                booleans.Append(i % 3 == 0);
            }
        }
        // Dictionary strings: indices into 4 values.
        var dictionary = new DictionaryArray(new DictionaryType(Int32Type.Default, StringType.Default, false),
            Fixed(Int32Type.Default, [.. Enumerable.Range(0, rows).Select(i => Maybe(i, i % 4))]), Strings(["red", "green", "blue", "ünïcode"]));
        // The engine's categoricals: UInt32 indices into string views.
        var viewDictionary = new StringViewArray.Builder().Append("north").Append("a south longer than twelve").Append("").Build();
        var categoricals = new DictionaryArray(new DictionaryType(UInt32Type.Default, StringViewType.Default, false),
            Fixed(UInt32Type.Default, [.. Enumerable.Range(0, rows).Select(i => Maybe(i, (uint)(i % 3)))]), viewDictionary);
        // Fixed-size binaries (16 bytes: uuids).
        byte[] fixedBytes = new byte[16 * rows];
        random.NextBytes(fixedBytes);
        var fixedSize = ArrowArrayFactory.BuildArray(new ArrayData(new FixedSizeBinaryType(16), rows, valid.Count(static v => !v), 0,
            [Validity(valid), new ArrowBuffer(fixedBytes)]));
        long[] micros = nanosecondRange
            ? [-9_000_000_000_000L, -1_500_000, -1_000_000, -999_999, 0, 1, 1_420_070_399_999_999, 1_420_070_400_000_000, 1_709_210_096_123_456, 9_000_000_000_000L]
            : [-62135596800_000_000L, -12_219_292_800_000_000L - 1, -1_500_000, -1_000_000, -999_999, 0, 1, 1_420_070_399_999_999, 1_420_070_400_000_000, 1_709_210_096_123_456, 253402300799_999_999];
        int[] days = [-719162, -141428, -141427, -1, 0, 1, 16436, 19782, 2932896];
        Int128[] decimals = [0, 1, -1, Int128.Parse("99999999999999999999999999999999999999"), Int128.Parse("-99999999999999999999999999999999999999"), 123456789, -50];

        // A struct {a int32, b struct {c string}} with nulls at both levels.
        bool[] structValid = [.. Enumerable.Range(0, rows).Select(i => i % 7 != 4)];
        bool[] innerValid = [.. Enumerable.Range(0, rows).Select(i => i % 3 != 1)];
        var innerType = new StructType([new Field("c", StringType.Default, true)]);
        var structType = new StructType([new Field("a", Int32Type.Default, true), new Field("b", innerType, true)]);
        IArrowArray structs = Struct(structType,
            [Fixed(Int32Type.Default, [.. Enumerable.Range(0, rows).Select(i => i % 4 == 0 ? (int?)null : i * 3)]),
                Struct(innerType, [Strings([.. Enumerable.Range(0, rows).Select(i => i % 8 == 0 ? null : "c" + i)])], innerValid)],
            structValid);

        // Lists of int64 (null lists, null and empty items; a null list over a non-empty range).
        List<int> offsets = [0];
        List<long?> items = [];
        bool[] listValid = new bool[rows];
        for (int i = 0; i < rows; i++)
        {
            listValid[i] = i % 6 != 5;
            int n = i % 4;
            for (int k = 0; k < n; k++) items.Add(k == 1 && i % 3 == 0 ? null : i * 10L + k);
            offsets.Add(items.Count);
        }
        IArrowArray lists = List(new ListType(new Field("item", Int64Type.Default, true)), [.. offsets], Fixed(Int64Type.Default, [.. items]), listValid);
        long[] largeOffsets = [.. offsets.Select(static o => (long)o)];
        IArrowArray largeLists = ArrowArrayFactory.BuildArray(new ArrayData(new LargeListType(new Field("item", Int64Type.Default, true)), rows,
            listValid.Count(static v => !v), 0, [Validity(listValid), new ArrowBuffer(MemoryMarshal.AsBytes(largeOffsets.AsSpan()).ToArray())],
            [Fixed(Int64Type.Default, [.. items]).Data]));

        // Maps string → int32 (null maps, null values).
        List<int> mapOffsets = [0];
        List<string?> keys = [];
        List<int?> mapValues = [];
        for (int i = 0; i < rows; i++)
        {
            for (int k = 0; k < i % 3; k++)
            {
                keys.Add($"k{k}");
                mapValues.Add(k == 0 && i % 2 == 0 ? null : i + k);
            }
            mapOffsets.Add(keys.Count);
        }
        var mapType = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
        var entries = new StructArray(mapType.KeyValueType, keys.Count, [Strings([.. keys]), Fixed(Int32Type.Default, [.. mapValues])], ArrowBuffer.Empty, 0);
        // The same maps over entries that start 2 entries into their struct (its data offset 2; the children not offset).
        var paddedEntries = new StructArray(mapType.KeyValueType, keys.Count + 2,
            [Strings(["junk0", "junk1", .. keys]), Fixed(Int32Type.Default, [-1, -2, .. mapValues])], ArrowBuffer.Empty, 0);
        var offsetEntries = (StructArray)paddedEntries.Slice(2, keys.Count);
        bool[] mapValid = [.. Enumerable.Range(0, rows).Select(i => i % 9 != 8)];
        IArrowArray maps = ArrowArrayFactory.BuildArray(new ArrayData(mapType, rows, mapValid.Count(static v => !v), 0,
            [Validity(mapValid), new ArrowBuffer(MemoryMarshal.AsBytes(mapOffsets.ToArray().AsSpan()).ToArray())], [entries.Data]));
        IArrowArray offsetMaps = ArrowArrayFactory.BuildArray(new ArrayData(mapType, rows, mapValid.Count(static v => !v), 0,
            [Validity(mapValid), new ArrowBuffer(MemoryMarshal.AsBytes(mapOffsets.ToArray().AsSpan()).ToArray())], [offsetEntries.Data]));
        // A struct whose field starts a value into its own data (its data offset 1).
        var offsetStructType = new StructType([new Field("y", Int64Type.Default, true)]);
        IArrowArray offsetChild = ArrowArrayFactory.BuildArray(Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows + 1).Select(i => i % 5 == 0 ? (long?)null : i * 7L)]).Data.Slice(1, rows));
        IArrowArray offsetStruct = Struct(offsetStructType, [offsetChild], [.. Enumerable.Range(0, rows).Select(i => i % 4 != 3)]);

        return Batch(
            ("bool", booleans.Build(), true),
            ("i8", Fixed(Int8Type.Default, [.. Enumerable.Range(0, rows).Select(i => Maybe(i, (sbyte)(i % 256 - 128)))]), true),
            ("i16", Fixed(Int16Type.Default, [.. Enumerable.Range(0, rows).Select(i => Maybe(i, (short)(i * 37 % 65536 - 32768)))]), true),
            ("i32", Fixed(Int32Type.Default, [.. Enumerable.Range(0, rows).Select(i => Maybe(i, i % 10 == 0 ? int.MinValue : i % 10 == 1 ? int.MaxValue : i * 1001))]), true),
            ("i64", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(i => Maybe(i, i % 10 == 0 ? long.MinValue : i % 10 == 1 ? long.MaxValue : random.NextInt64()))]), true),
            ("f32", Fixed(FloatType.Default, [.. Enumerable.Range(0, rows).Select(i => Maybe(i, (i % 8) switch { 0 => float.NaN, 1 => -0f, 2 => 0f, 3 => float.PositiveInfinity, _ => i * 0.5f }))]), true),
            ("f64", Fixed(DoubleType.Default, [.. Enumerable.Range(0, rows).Select(i => Maybe(i, (i % 8) switch { 0 => double.NaN, 1 => -0d, 2 => double.MinValue, 3 => double.NegativeInfinity, _ => i / 3.0 }))]), true),
            ("s", strings.Build(), true),
            ("ls", large.Build(), true),
            ("sv", views.Build(), true),
            ("dict", dictionary, true),
            ("bin", binaries.Build(), true),
            ("fixed", fixedSize, true),
            ("date", Fixed(Date32Type.Default, [.. Enumerable.Range(0, rows).Select(i => Maybe(i, days[i % days.Length]))]), true),
            ("ts", Fixed(new TimestampType(TimeUnit.Microsecond, (string?)null), [.. Enumerable.Range(0, rows).Select(i => Maybe(i, micros[i % micros.Length]))]), true),
            ("tstz", Fixed(new TimestampType(TimeUnit.Microsecond, "UTC"), [.. Enumerable.Range(0, rows).Select(i => Maybe(i, micros[(i + 3) % micros.Length]))]), true),
            ("tsns", Fixed(new TimestampType(TimeUnit.Nanosecond, "UTC"), [.. Enumerable.Range(0, rows).Select(i => Maybe(i, (i % 3 - 1) * 1_234_567_891_234L + i))]), true),
            ("tsms", Fixed(new TimestampType(TimeUnit.Millisecond, (string?)null), [.. Enumerable.Range(0, rows).Select(i => Maybe(i, (i - rows / 2) * 86_400_123L))]), true),
            ("dec38", Fixed(new Decimal128Type(38, 10), [.. Enumerable.Range(0, rows).Select(i => Maybe(i, decimals[i % decimals.Length]))]), true),
            ("dec9", Fixed(new Decimal128Type(9, 2), [.. Enumerable.Range(0, rows).Select(i => Maybe(i, (Int128)(i * 1001 % 999_999_999 - 500_000)))]), true),
            ("st", structs, true),
            ("list", lists, true),
            ("llist", largeLists, true),
            ("map", maps, true),
            ("cat", categoricals, true),
            ("binv", binaryViews.Build(), true),
            ("lbin", largeBinaries.Build(), true),
            ("mapoff", offsetMaps, true),
            ("stoff", offsetStruct, true));
    }

    [Theory]
    [InlineData(OrcCompression.None)]
    [InlineData(OrcCompression.Zlib)]
    [InlineData(OrcCompression.Snappy)]
    [InlineData(OrcCompression.Zstd)]
    [InlineData(OrcCompression.Lz4)]
    public void Every_type_round_trips(OrcCompression codec)
    {
        RecordBatch batch = Everything(2000, 7);
        var (bytes, result) = Write($"everything_{codec.ToString().ToLowerInvariant()}", new OrcWriteOptions { Compression = codec, CompressionBlockSize = 4096 }, batch);
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        Assert.Equal(2000, result.Rows);
    }

    [Fact]
    public void Timestamps_within_nanoseconds_round_trip()
    {
        // (for oracles that read timestamps as nanoseconds: pyarrow)
        foreach (OrcCompression codec in (OrcCompression[])[OrcCompression.None, OrcCompression.Zlib])
        {
            RecordBatch batch = Everything(3000, 13, nanosecondRange: true);
            var (bytes, _) = Write($"nanorange_{codec.ToString().ToLowerInvariant()}", new OrcWriteOptions { Compression = codec }, batch);
            Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        }
    }

    [Theory]
    [InlineData(TimeUnit.Second)]
    [InlineData(TimeUnit.Millisecond)]
    [InlineData(TimeUnit.Microsecond)]
    [InlineData(TimeUnit.Nanosecond)]
    public void Timestamps_ORC_readers_read_a_second_late_are_refused(TimeUnit unit)
    {
        // Before 1970 the seconds are cut toward zero where the fraction reaches a millisecond, and readers take one
        // off again: right for every value but those of the last second before 1970 whose fraction (from the second
        // before) reaches a millisecond, which every reader (ORC Java, ORC C++, this one) reads a second late, in a
        // file ORC Java writes too (checked: OrcRows.java on Java's own file of these values). Those are refused.
        (long[] Safe, long[] Late) values = unit switch
        {
            TimeUnit.Second => ([-1, -2, -86_401, 0, 1], []),
            TimeUnit.Millisecond => ([-1000L, -1001, -2000, -86_400_001, 0, 1], [-1L, -500, -999]),
            TimeUnit.Microsecond => ([-999_999L, -1_000_000, -1_000_001, -1_500_000, -2_000_000, -86_400_000_001, 0, 1],
                [-1L, -999, -1000, -500_000, -999_000]),
            _ => ([-999_000_001L, -999_999_999, -1_000_000_000, -1_000_000_001, -86_400_000_000_001, 0, 1],
                [-1L, -999_999, -1_000_000, -999_000_000]),
        };
        (long[] safe, long[] late) = values;
        RecordBatch Of(long[] values) => Batch(
            ("ts", Fixed(new TimestampType(unit, (string?)null), [.. values.Select(static m => (long?)m)]), true),
            ("tstz", Fixed(new TimestampType(unit, "UTC"), [.. values.Select(static m => (long?)m)]), true));
        RecordBatch batch = Of(safe);
        var (bytes, _) = Write($"before1970_{unit}", new OrcWriteOptions(), batch);
        Assert.Equal([.. safe.Select(static m => $"{m} | {m}")], Read(bytes, batch.Schema));
        foreach (long value in late)
        {
            foreach (string column in (string[])["ts", "tstz"])
            {
                RecordBatch one = Batch((column, Fixed(new TimestampType(unit, column == "ts" ? null : "UTC"), [(long?)value]), true));
                var e = Assert.Throws<OrcValueException>(() => Write("late", new OrcWriteOptions(), one));
                Assert.Contains($"'{column}'", e.Message);
                Assert.Contains("1969-12-31 23:59:59.", e.Message);
                Assert.Contains("one second late", e.Message);
            }
            // Among values that are written, too.
            Assert.Throws<OrcValueException>(() => Write("late", new OrcWriteOptions(), Of([.. safe, value])));
        }
    }

    /// <summary>The rows a batch reads back as, read with its types (large strings and dictionaries rendered as their strings).</summary>
    internal static List<string> Expected(RecordBatch batch) => ArrowRender.Rows(batch);

    [Fact]
    public void Time_columns_are_written_as_microseconds()
    {
        RecordBatch batch = Batch(
            ("t64", Fixed<long>(new Time64Type(TimeUnit.Microsecond), [0L, 86_399_999_999L, null, 1L]), true),
            ("t64ns", Fixed<long>(new Time64Type(TimeUnit.Nanosecond), [0L, 86_399_999_999_000L, null, 1000L]), true),
            ("t32", Fixed<int>(new Time32Type(TimeUnit.Millisecond), [0, 86_399_999, null, 1]), true));
        var (bytes, _) = Write("time", new OrcWriteOptions(), batch);
        Assert.Equal(["0 | 0 | 0", "86399999999 | 86399999999 | 86399999000", "null | null | null", "1 | 1 | 1000"], Read(bytes));
        // The refusal names the value with every digit of its fraction (a time of day; else its nanoseconds).
        foreach ((long nanos, string text) in (ReadOnlySpan<(long, string)>)[(1, "00:00:00.000000001"), (3_600_000_000_099, "01:00:00.000000099"),
                     (86_399_999_999_999, "23:59:59.999999999"), (86_400_000_000_001, "86400000000001 nanoseconds"), (-1, "-1 nanoseconds")])
        {
            RecordBatch finer = Batch(("t", Fixed<long>(new Time64Type(TimeUnit.Nanosecond), [nanos]), true));
            var e = Assert.Throws<OrcValueException>(() => Write("time_fine", new OrcWriteOptions(), finer));
            Assert.Equal($"The value of ORC column 't' {text} has a fraction finer than the microseconds ORC times keep.", e.Message);
        }
    }

    [Fact]
    public void Dictionary_columns_are_written_as_their_values()
    {
        // Indices of several integer types (nulls at any index, out of range ones too) into sliced dictionaries of large
        // strings and binaries (string views: Everything's categoricals): each the bytes of the plain column it stands for.
        string[] words = ["", "apple", "a value longer than twelve bytes", "ünïcode"];
        var largeStrings = new LargeStringArray.Builder();
        var binaries = new BinaryArray.Builder();
        foreach (string w in (string[])["zz", .. words])
        {
            largeStrings.Append(w);
            binaries.Append(System.Text.Encoding.UTF8.GetBytes(w));
        }
        int rows = 40;
        int?[] at = [.. Enumerable.Range(0, rows).Select(static i => i % 5 == 3 ? (int?)null : i % 4)];
        IArrowArray Indices(IArrowType type) => type switch
        {
            Int8Type => Fixed(Int8Type.Default, [.. at.Select(static i => (sbyte?)i)]),
            UInt16Type => Fixed(UInt16Type.Default, [.. at.Select(static i => (ushort?)i)]),
            _ => Fixed(UInt64Type.Default, [.. at.Select(static i => (ulong?)i)]),
        };
        // A null row's index may point anywhere: one past the dictionary's end.
        IArrowArray OutOfRange(IArrowArray indices)
        {
            ArrayData d = indices.Data;
            byte[] values = d.Buffers[1].Span.ToArray();
            int width = values.Length / rows;
            for (int i = 0; i < rows; i++)
            {
                if (at[i] is null) values[i * width] = 99;
            }
            return ArrowArrayFactory.BuildArray(new ArrayData(d.DataType, d.Length, d.NullCount, d.Offset, [d.Buffers[0], new ArrowBuffer(values)]));
        }
        IArrowArray Dictionary(IArrowType index, IArrowArray values) =>
            new DictionaryArray(new DictionaryType(index, values.Data.DataType, false), OutOfRange(Indices(index)), ArrowArrayFactory.Slice(values, 1, 4));
        IArrowArray large = largeStrings.Build();
        RecordBatch batch = Batch(
            ("large", Dictionary(Int8Type.Default, large), true),
            ("binary", Dictionary(UInt16Type.Default, binaries.Build()), true),
            ("unsigned", Dictionary(UInt64Type.Default, large), true));
        RecordBatch plain = Batch(
            ("large", Strings([.. at.Select(i => i is int k ? words[k] : null)]), true),
            ("binary", Binaries([.. at.Select(i => i is int k ? System.Text.Encoding.UTF8.GetBytes(words[k]) : null)]), true),
            ("unsigned", Strings([.. at.Select(i => i is int k ? words[k] : null)]), true));
        foreach (OrcCompression codec in (ReadOnlySpan<OrcCompression>)[OrcCompression.None, OrcCompression.Zstd])
        {
            var (bytes, _) = Write("dictionaries", new OrcWriteOptions { Compression = codec, RowIndexStride = 8, BloomFilterColumns = "*" }, batch);
            var (expected, _) = Write("dictionaries_plain", new OrcWriteOptions { Compression = codec, RowIndexStride = 8, BloomFilterColumns = "*" }, plain);
            Assert.Equal(Read(expected), Read(bytes));
            Assert.Equal(expected, bytes);
        }

        static IArrowArray Binaries(byte[]?[] values)
        {
            var builder = new BinaryArray.Builder();
            foreach (byte[]? v in values)
            {
                if (v is null) builder.AppendNull();
                else builder.Append(v);
            }
            return builder.Build();
        }
    }

    [Fact]
    public void A_file_without_rows_has_no_stripes()
    {
        RecordBatch batch = Everything(0, 1);
        var (bytes, result) = Write("empty", new OrcWriteOptions(), batch);
        Assert.Empty(result.Stripes);
        using OrcFile file = OrcFile.Open(bytes);
        Assert.Equal(0, file.RowCount);
        Assert.Equal(0, file.StripeCount);
        Assert.Equal(batch.Schema.FieldsList.Select(static f => f.Name), file.Schema.FieldsList.Select(static f => f.Name));
        Assert.Empty(Read(bytes));
    }

    [Fact]
    public void Slices_of_batches_write_their_rows()
    {
        RecordBatch batch = Everything(300, 3);
        RecordBatch[] slices = [batch.Slice(0, 7), batch.Slice(7, 1), batch.Slice(8, 101), batch.Slice(109, 191)];
        var (bytes, _) = Write("slices", new OrcWriteOptions(), slices);
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
    }

    [Fact]
    public void Stripes_are_cut_by_size()
    {
        RecordBatch batch = Everything(20_000, 11);
        var (bytes, result) = Write("stripes", new OrcWriteOptions { StripeBytes = 64 * 1024, Compression = OrcCompression.Zstd }, batch, batch.Slice(5, 9000));
        Assert.True(result.Stripes.Length > 3, $"{result.Stripes.Length} stripes");
        Assert.Equal(29_000, result.Stripes.Sum(static s => (long)s.Rows));
        Assert.Equal([.. Expected(batch), .. Expected(batch.Slice(5, 9000))], Read(bytes, batch.Schema));
        // The first stripe right after the magic, each after the one before.
        Assert.Equal(3ul, result.Stripes[0].Offset);
        for (int i = 1; i < result.Stripes.Length; i++)
        {
            OrcStripeInfo before = result.Stripes[i - 1];
            Assert.Equal(before.Offset + before.IndexLength + before.DataLength + before.FooterLength, result.Stripes[i].Offset);
        }
    }

    [Fact]
    public void Nulls_late_in_stripes_after_stripes_without_them_round_trip()
    {
        // Stripes of one 8192-row segment each: the first without nulls (no PRESENT stream), then a null thousands of
        // rows into a stripe (the true bits before it written then), one null alone, and nulls in the last rows.
        long?[] values = [.. Enumerable.Range(0, 30_000).Select(static i => i is 12_345 or 20_000 or >= 29_990 ? null : (long?)(i * 2_654_435_761L % 1_000_003))];
        RecordBatch batch = Batch(("v", Longs(values), true));
        var (bytes, result) = Write("late_nulls", new OrcWriteOptions { Compression = OrcCompression.None, StripeBytes = 16 * 1024 }, batch);
        Assert.Equal(4, result.Stripes.Length);
        Assert.Equal(ArrowRender.Rows(batch), Read(bytes));
        using OrcFile file = OrcFile.Open(bytes);
        Assert.Equal(30_000ul - 12, file.FileStatistics[1].Values);
        Assert.True(file.FileStatistics[1].HasNull);
    }

    [Fact]
    public void Pending_bytes_count_the_PRESENT_runs_columns_without_nulls_would_take()
    {
        // Booleans all false, no null: the DATA stream's runs of zero bytes take 2 bytes per 130 bytes (1040 values)
        // written out. The PRESENT bits are not written without a null, yet the stripe's size counts the runs they would
        // make, the same again, so stripes are cut where they were when the bits were written.
        foreach (int rows in (int[])[1039, 1040, 10_399, 10_400])
        {
            var falses = new BooleanArray.Builder();
            for (int i = 0; i < rows; i++) falses.Append(false);
            RecordBatch batch = Batch(("b", falses.Build(), true));
            using var writer = OrcWriter.Create(new MemoryStream(), batch.Schema);
            writer.Write(batch);
            Assert.Equal(2 * 2L * (rows / 1040), writer.PendingBytes);
        }
    }

    [Fact]
    public async Task Strings_are_dictionary_encoded_where_they_repeat()
    {
        int rows = 100_000;
        var repeated = new StringArray.Builder();
        var distinct = new StringArray.Builder();
        var turning = new StringArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            repeated.Append("r" + i % 100);
            distinct.Append("d" + i);
            // Repeating at first, then distinct (0.9 of the stripe's values in the end): judged on its first 10000 values
            // (as ORC Java judges), the dictionary is kept.
            turning.Append(i < StringColumnWriter.EarlyCheck ? "t" + i % 10 : "t" + i);
        }
        RecordBatch batch = Batch(("repeated", repeated.Build(), false), ("distinct", distinct.Build(), false), ("turning", turning.Build(), false));
        var (bytes, _) = Write("dictionary", new OrcWriteOptions(), batch);
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        using OrcFile file = OrcFile.Open(bytes);
        using OrcStripe stripe = await file.ReadStripeAsync(0, static _ => true, false, default);
        Assert.Equal(OrcEncodingKind.DictionaryV2, stripe.Encoding(1));
        Assert.Equal(100u, stripe.DictionarySize(1));
        Assert.Equal(OrcEncodingKind.DirectV2, stripe.Encoding(2));
        Assert.Equal(OrcEncodingKind.DictionaryV2, stripe.Encoding(3));
        Assert.Equal(90_010u, stripe.DictionarySize(3));
        Assert.Equal(OrcEncodingKind.Direct, stripe.Encoding(0));
    }

    [Fact]
    public void Columns_without_values_read_back_as_nulls()
    {
        int rows = 50;
        bool[] none = new bool[rows];
        var structType = new StructType([new Field("x", Int32Type.Default, true)]);
        RecordBatch batch = Batch(
            ("s", Strings(new string?[rows]), true),
            ("i", Fixed(Int64Type.Default, new long?[rows]), true),
            ("st", Struct(structType, [Fixed(Int32Type.Default, new int?[rows])], none), true),
            ("l", List(new ListType(new Field("item", Int64Type.Default, true)), new int[rows + 1], Fixed<long>(Int64Type.Default, []), none), true),
            ("short", Strings([.. Enumerable.Range(0, rows).Select(static i => i % 2 == 0 ? null : "x")]), true));
        var (bytes, result) = Write("all_null", new OrcWriteOptions(), batch);
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        Assert.Equal(0ul, result.Statistics[1].Values);
        Assert.True(result.Statistics[1].HasNull);
    }

    [Fact]
    public void Unwritable_types_and_LZO_are_refused_by_name()
    {
        RecordBatch unsigned = Batch(("u", Fixed<uint>(UInt32Type.Default, [1u]), true));
        var e = Assert.Throws<NotSupportedException>(() => OrcWriter.Create(new MemoryStream(), unsigned.Schema));
        Assert.Contains("'u'", e.Message);
        RecordBatch nested = Batch(("st", Struct(new StructType([new Field("h", HalfFloatType.Default, true)]), [Fixed<Half>(HalfFloatType.Default, [(Half)1])], [true]), true));
        e = Assert.Throws<NotSupportedException>(() => OrcWriter.Create(new MemoryStream(), nested.Schema));
        Assert.Contains("'st.h'", e.Message);
        // Decimals of other widths are fixed-size binaries to Arrow: never written as their bytes.
        foreach (IArrowType type in (IArrowType[])[new Decimal32Type(9, 2), new Decimal64Type(18, 2), new Decimal256Type(40, 2)])
        {
            e = Assert.Throws<NotSupportedException>(() => OrcWriter.Create(new MemoryStream(), new Schema([new Field("d", type, true)], null)));
            Assert.Contains("'d'", e.Message);
        }
        e = Assert.Throws<NotSupportedException>(() => OrcWriter.Create(new MemoryStream(), Batch(("i", Longs(1), true)).Schema, new OrcWriteOptions { Compression = OrcCompression.Lzo }));
        Assert.Contains("LZO", e.Message);
    }

    [Fact]
    public void Wall_clock_timestamps_name_UTC_as_the_writers_zone()
    {
        RecordBatch wall = Batch(("ts", Fixed<long>(new TimestampType(TimeUnit.Microsecond, (string?)null), [1L]), true));
        RecordBatch instants = Batch(("ts", Fixed<long>(new TimestampType(TimeUnit.Microsecond, "UTC"), [1L]), true));
        Assert.Equal("UTC", Zone(Write("zone_wall", new OrcWriteOptions(), wall).Bytes));
        Assert.Null(Zone(Write("zone_instant", new OrcWriteOptions(), instants).Bytes));

        static string? Zone(byte[] bytes)
        {
            using OrcFile file = OrcFile.Open(bytes);
            using OrcStripe stripe = file.ReadStripeAsync(0, static _ => true, false, default).AsTask().GetAwaiter().GetResult();
            return stripe.Footer.WriterTimezone;
        }
    }

    [Fact]
    public void Type_attributes_and_user_metadata_are_written()
    {
        Dictionary<string, string> id(int n, bool required) => new() { ["ORC:attribute:iceberg.id"] = $"{n}", ["ORC:attribute:iceberg.required"] = required ? "true" : "false", ["other"] = "x" };
        var listType = new ListType(new Field("element", Int32Type.Default, true, id(3, false)));
        var schema = new Schema([new Field("a", Int64Type.Default, false, id(1, true)), new Field("l", listType, true, id(2, false))], null);
        var batch = new RecordBatch(schema, [Longs(1), List(listType, [0, 1], Fixed<int>(Int32Type.Default, [5]), [true])], 1);
        var (bytes, _) = Write("attributes", new OrcWriteOptions { UserMetadata = [new("delete-type", "position"u8.ToArray())] }, batch);
        using OrcFile file = OrcFile.Open(bytes);
        Assert.Equal([new("iceberg.id", "1"), new("iceberg.required", "true")], file.Footer.Types[1].Attributes);
        Assert.Equal([new("iceberg.id", "3"), new("iceberg.required", "false")], file.Footer.Types[3].Attributes);
        Assert.Empty(file.Footer.Types[0].Attributes);
        Assert.Equal("position"u8.ToArray(), file.UserMetadata["delete-type"].ToArray());
    }
}
