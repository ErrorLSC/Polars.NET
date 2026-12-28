using System.IO.Compression;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.Parquet.ParquetDatasetRequestTests;

namespace Seseragi.Files.Tests;

/// <summary>
/// Datasets of ORC, Arrow IPC (files and streams) and lines of JSON read from the last row to the first: the rows of the whole read, turned round, whatever the threads, the
/// filter, the most rows asked for and the store; and no more read of the files than those rows take.
/// </summary>
public sealed class DatasetFromEndTests
{
    private static readonly DictionaryType s_names = new(Int32Type.Default, StringType.Default, false);

    private static readonly Schema s_schema = new([new("x", Int32Type.Default, true), new("v", DoubleType.Default, true), new("ok", BooleanType.Default, true), new("s", StringType.Default, true),
        new("l", new ListType(Int32Type.Default), true)], null);

    private static readonly Schema s_withNames = new([.. s_schema.FieldsList, new("name", s_names, true)], null);

    /// <summary>The rows of the files, one of them without any.</summary>
    private static readonly int[] s_files = [900, 0, 1300, 250];

    private readonly MemoryFileStore _store = new();

    private static RecordBatch Rows(Schema schema, int first, int count)
    {
        int[] rows = [.. Enumerable.Range(first, count)];
        var x = new Int32Array.Builder();
        var v = new DoubleArray.Builder();
        var ok = new BooleanArray.Builder();
        var s = new StringArray.Builder();
        var l = new ListArray.Builder(Int32Type.Default);
        var items = (Int32Array.Builder)l.ValueBuilder;
        foreach (int i in rows)
        {
            x.Append(i);
            v.Append(i % 5 == 0 ? (double?)null : i % 50 * 0.5);
            ok.Append(i % 3 == 0);
            s.Append(i % 11 == 0 ? $"a text too long for a view, of row {i}" : $"r{i % 7}");
            l.Append();
            for (int n = 0; n < i % 4; n++) items.Append(i + n);
        }
        IArrowArray[] columns = [x.Build(), v.Build(), ok.Build(), s.Build(), l.Build()];
        // Another dictionary in every batch.
        if (schema == s_withNames)
            columns = [.. columns, new DictionaryArray(s_names, new Int32Array.Builder().AppendRange(rows.Select(static i => i % 3)).Build(), new StringArray.Builder().AppendRange([$"a{first}", $"b{first}", $"c{first}"]).Build())];
        return new(schema, columns, count);
    }

    private byte[] Bytes(string format, int first, int count)
    {
        Schema schema = format == "stream" ? s_withNames : s_schema;
        using var stream = new MemoryStream();
        // Batches, stripes and chunks of 200 rows and fewer.
        RecordBatch[] batches = [.. Enumerable.Range(0, (count + 199) / 200).Select(b => Rows(schema, first + b * 200, Math.Min(200, count - b * 200)))];
        switch (format)
        {
            case "orc":
                using (OrcWriter orc = OrcWriter.Create(stream, schema, new() { StripeBytes = 4096, RowIndexStride = 100, LeaveOpen = true }))
                {
                    foreach (RecordBatch batch in batches) orc.Write(batch);
                    orc.Complete();
                }
                break;
            case "json":
                JsonWriter.Write(stream, schema, batches, new() { LeaveOpen = true });
                break;
            default:
                IpcWriter.Write(stream, schema, batches, new() { Format = format == "stream" ? IpcFormat.Stream : IpcFormat.File, LeaveOpen = true });
                break;
        }
        return stream.ToArray();
    }

    /// <summary>What a read asks, of any of the formats.</summary>
    private sealed record Ask(int Threads = 1, ScalarExpr? Filter = null, long? MaxRows = null, bool FromEnd = false, bool Tests = false, string[]? Columns = null);

    private static readonly RowMarks s_evens = new(s_schema, ["x"], static v => int.Parse(v[0]!) % 2 == 0);

    private async Task<List<string>> Read(IFileStore store, string format, Ask ask, bool useAsync)
    {
        string[] paths = [.. s_files.Select((_, i) => $"t/p={i % 2}/{i}.{format}")];
        IRowTest[] tests = ask.Tests ? [s_evens] : [];
        bool filters = ask.Filter is not null || ask.Tests;
        IDisposable dataset;
        IDatasetBatchReader reader;
        switch (format)
        {
            case "orc":
                OrcDataset orc = await OrcDataset.OpenAsync(paths.Select(static p => new OrcDatasetFile(p)), new() { Store = store, FilePathColumn = "path", Partitioning = HivePartitioning.On });
                (dataset, reader) = (orc, orc.OpenReader(new() { MaxDegreeOfParallelism = ask.Threads, Filter = ask.Filter, FilterRows = filters, RowTests = tests, MaxRows = ask.MaxRows, FromEnd = ask.FromEnd, Columns = ask.Columns, SliceRows = 100 }));
                break;
            case "json":
                JsonDataset json = await JsonDataset.OpenAsync(paths.Select(static p => new JsonDatasetFile(p)), new() { Store = store, FilePathColumn = "path", Partitioning = HivePartitioning.On });
                (dataset, reader) = (json, json.OpenReader(new() { MaxDegreeOfParallelism = ask.Threads, Filter = ask.Filter, FilterRows = filters, MaxRows = ask.MaxRows, FromEnd = ask.FromEnd, Columns = ask.Columns, UnitBytes = 3000, BatchSize = 30 }));
                break;
            default:
                IpcDataset ipc = await IpcDataset.OpenAsync(paths.Select(static p => new IpcDatasetFile(p)), new() { Store = store, FilePathColumn = "path", Partitioning = HivePartitioning.On });
                (dataset, reader) = (ipc, ipc.OpenReader(new() { MaxDegreeOfParallelism = ask.Threads, Filter = ask.Filter, FilterRows = filters, RowTests = tests, MaxRows = ask.MaxRows, FromEnd = ask.FromEnd, Columns = ask.Columns }));
                break;
        }
        List<string> rows = [];
        using (dataset)
        using (reader)
        {
            if (!useAsync)
            {
                foreach (RecordBatch batch in reader.ReadBatches())
                    using (batch) rows.AddRange(ArrowRender.Rows(batch));
            }
            else
            {
                await foreach (RecordBatch batch in reader.ReadBatchesAsync())
                    using (batch) rows.AddRange(ArrowRender.Rows(batch));
            }
        }
        return rows;
    }

    private static ScalarExpr Compare(BinaryOp op, string column, LiteralValue value) => ScalarExpr.NewBinary(op, ScalarExpr.NewColumn(column), ScalarExpr.NewLiteral(value));

    [Theory]
    [InlineData("orc")]
    [InlineData("ipc")]
    [InlineData("stream")]
    [InlineData("json")]
    public async Task TheRows_AreThoseOfTheWholeRead_TurnedRound(string format)
    {
        for (int i = 0, first = 0; i < s_files.Length; first += s_files[i++]) _store.Add($"t/p={i % 2}/{i}.{format}", Bytes(format, first, s_files[i]));
        foreach (IFileStore store in (IFileStore[])[new LocalStore(_store), new RemoteStore(_store)])
        {
            ScalarExpr?[] filters = [null, Compare(BinaryOp.Lt, "x", LiteralValue.NewInt64(1000)), Compare(BinaryOp.Eq, "s", LiteralValue.NewString("r3")), Compare(BinaryOp.Lt, "x", LiteralValue.NewInt64(0)),
                ScalarExpr.NewBinary(BinaryOp.And, Compare(BinaryOp.Eq, "p", LiteralValue.NewInt64(0)), Compare(BinaryOp.GtEq, "v", LiteralValue.NewFloat64(12))),
                // A part no reader knows what to do with is left to whoever reads.
                ScalarExpr.NewBinary(BinaryOp.And, Compare(BinaryOp.Eq, "none", LiteralValue.NewInt64(0)), Compare(BinaryOp.GtEq, "x", LiteralValue.NewInt64(1700)))];
            foreach (ScalarExpr? filter in filters)
            {
                foreach (bool tests in (bool[])[false, format != "json"])
                {
                    Ask forward = new(1, filter, Tests: tests);
                    List<string> expected = await Read(store, format, forward, false);
                    Assert.Equal(filter == filters[3], expected.Count == 0);
                    expected.Reverse();
                    foreach (int threads in (int[])[1, 4])
                    {
                        foreach (long? most in (long?[])[null, 1, 7, 333, 1551])
                        {
                            Ask turned = forward with { Threads = threads, MaxRows = most, FromEnd = true };
                            Assert.Equal(expected.Take((int)(most ?? int.MaxValue)), await Read(store, format, turned, useAsync: threads == 4 && most is null or 333));
                        }
                    }
                }
            }
            // Of some columns, and of none that the files hold.
            foreach (string[] columns in (string[][])[["l", "x"], ["p"]])
            {
                List<string> some = await Read(store, format, new(Columns: columns), false);
                some.Reverse();
                Assert.Equal(2450, some.Count);
                Assert.Equal(some, await Read(store, format, new(4, Columns: columns, FromEnd: true), false));
            }
        }
    }

    /// <summary>Of a damaged file the error names the line it is on, counted from the start, though the lines before it were not read for rows; the first one damaged where the count meets another.</summary>
    [Theory]
    [InlineData(700, null, "Line 701")]
    [InlineData(700, 20, "Line 21")]
    [InlineData(3, null, "Line 4")]
    public void AnErrorNamesItsLine(int wrong, int? before, string named)
    {
        string[] lines = [.. Enumerable.Range(0, 1000).Select(static i => $$"""{"x":{{i}}}""")];
        lines[wrong] = """{"x":}""";
        if (before is { } b) lines[b] = "[1]";
        _store.Add("a.json", Encoding.UTF8.GetBytes("""{"x":-1}""" + "\n"));
        _store.Add("b.json", Encoding.UTF8.GetBytes(string.Join('\n', lines)));
        using JsonDataset dataset = JsonDataset.Open([new JsonDatasetFile("a.json"), new JsonDatasetFile("b.json")], new() { Store = _store });
        foreach (int threads in (int[])[1, 4])
        {
            JsonReadOptions options = new() { FromEnd = true, UnitBytes = 500, MaxDegreeOfParallelism = threads };
            using JsonDatasetReader reader = dataset.OpenReader(options);
            JsonFormatException error = Assert.Throws<JsonFormatException>(() => { foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose(); });
            Assert.Contains($"b.json: {named}:", error.Message);
            // Nobody gets as far as it.
            using JsonDatasetReader few = dataset.OpenReader(options with { MaxRows = 40 });
            Assert.Equal(40, few.ReadBatches().Sum(static batch => { using (batch) return batch.Length; }));
        }
    }

    [Fact]
    public void WhatHasNoEndToReadFrom_IsRefused()
    {
        using var packed = new MemoryStream();
        using (var gzip = new GZipStream(packed, CompressionLevel.Fastest, leaveOpen: true)) gzip.Write("{\"x\":1}\n"u8);
        _store.Add("a.json.gz", packed.ToArray());
        _store.Add("a.json", "{\"x\":1}\n"u8.ToArray());
        _store.Add("a.arrow", Bytes("ipc", 0, 10));
        using JsonDataset compressed = JsonDataset.Open([new JsonDatasetFile("a.json.gz")], new() { Store = _store }), plain = JsonDataset.Open([new JsonDatasetFile("a.json")], new() { Store = _store }),
            document = JsonDataset.Open([new JsonDatasetFile("a.json")], new() { Store = _store, Format = JsonFormat.Document });
        using IpcDataset ipc = IpcDataset.Open([new IpcDatasetFile("a.arrow")], new() { Store = _store, FileRowIndexColumn = "row" });
        using JsonDatasetReader reader = compressed.OpenReader(new() { FromEnd = true });
        Assert.Throws<NotSupportedException>(() => reader.ReadBatches().Count());
        Assert.Throws<ArgumentException>(() => document.OpenReader(new() { FromEnd = true }));
        Assert.Throws<ArgumentException>(() => plain.OpenReader(new() { FromEnd = true, RowIndexColumn = "row" }));
        Assert.Throws<ArgumentException>(() => ipc.OpenReader(new() { FromEnd = true }));

        Assert.False(new TextDatasetStatistics(_store, compressed.Files, compressed.Versions, static (_, _) => 1).ArePlain);
        Assert.False(new TextDatasetStatistics(_store, [.. plain.Files, .. compressed.Files], new FileVersions(2), static (_, _) => 1).ArePlain);
        Assert.True(new TextDatasetStatistics(_store, plain.Files, plain.Versions, static (_, _) => 1).ArePlain);
    }
}
