using System.Data;
using System.Data.Common;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Linq;
using Kaminari.Sql;

namespace Kaminari.Tests;

/// <summary>Frames of what databases and Apache Arrow give, and given on to them.</summary>
public sealed class ExchangeTests
{
    public sealed record Item(int Id, Guid Key, string? Name, decimal? Price, DateTime At, byte[]? Raw);

    public sealed record Tagged(int Id, DayOfWeek Day, string?[] Tags);

    private static readonly Item[] Items =
    [
        new(1, Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"), "a", 1.5m, new(2024, 2, 29, 1, 2, 3), [1, 2]),
        new(2, Guid.Parse("10112233-4455-6677-8899-aabbccddeeff"), null, null, new(2023, 1, 1), null),
    ];

    private static DataTable Table()
    {
        DataTable table = new();
        foreach (var (name, type) in ((string, Type)[])[("Id", typeof(int)), ("Key", typeof(Guid)), ("Name", typeof(string)), ("Price", typeof(decimal)), ("At", typeof(DateTime)), ("Raw", typeof(byte[]))]) table.Columns.Add(name, type);
        foreach (Item item in Items) table.Rows.Add(item.Id, item.Key, item.Name, item.Price, item.At, item.Raw);
        return table;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AReader_GivesAFrame_OfItsCurrentResult(bool async)
    {
        using DataTable first = Table(), second = new() { Columns = { { "n", typeof(long) } } };
        using DataTableReader reader = new([first, second]);
        using DataFrame items = async ? await DataFrame.FromReaderAsync(reader) : DataFrame.FromReader(reader);
        Assert.Equivalent(Items, items.As<Item>().ToList(), strict: true);
        Guid key = Items[1].Key;
        Assert.Equal([2], items.Sql($"SELECT Id FROM self WHERE Key = {key}").ToList<int>());
        // The reader is the caller's still.
        Assert.True(reader.NextResult());
        using DataFrame none = DataFrame.FromReader(reader);
        Assert.Equal((0, "n  long?"), (none.RowCount, none.Schema.ToString()));
        Assert.False(reader.IsClosed);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => DataFrame.FromReaderAsync(reader, new(true)));
    }

    [Fact]
    public void AFrame_IsReadAsADatabaseIs()
    {
        DataFrame<Item> items = DataFrame.From(Items);
        using DbDataReader reader = items.ToDataReader();
        items.Dispose(); // (The reader holds the rows.)
        Assert.True(reader.HasRows);
        using DataTable loaded = new();
        loaded.Load(reader);
        Assert.Equal(Table().Rows.Cast<DataRow>().Select(static r => r.ItemArray), loaded.Rows.Cast<DataRow>().Select(static r => r.ItemArray));
        Assert.Throws<ObjectDisposedException>(items.ToDataReader);
    }

    [Fact]
    public async Task Batches_ShareTheirMemory_AndOutliveTheFrame()
    {
        Tagged[] rows = [.. Enumerable.Range(0, 70_000).Select(static i => new Tagged(i, (DayOfWeek)(i % 7), i % 3 == 0 ? [] : [$"t{i % 5}", null]))];
        DataFrame<Tagged> frame = DataFrame.From(rows);
        // (An enum's names lie in a dictionary; a query says they are texts, and so they are given.)
        using DataFrame days = frame.Sql("SELECT Day FROM self").ToDataFrame();
        using IArrowArrayStream texts = days.ToArrowStream();
        using (RecordBatch batch = await texts.ReadNextRecordBatchAsync()) Assert.Equal((texts.Schema.FieldsList[0].DataType.TypeId, "Monday"), (batch.Column(0).Data.DataType.TypeId, ((StringViewArray)batch.Column(0)).GetString(1)));
        RecordBatch[] batches = frame.ToArrow();
        using IArrowArrayStream stream = frame.ToArrowStream();
        frame.Dispose();
        Assert.Equal((2, 70_000), (batches.Length, batches.Sum(static b => b.Length)));
        DataFrame back = DataFrame.FromArrow(stream.Schema, batches), streamed = await DataFrame.FromArrowAsync(stream);
        foreach (RecordBatch batch in batches) batch.Dispose();
        foreach (DataFrame one in (DataFrame[])[back, streamed])
        {
            using (one) Assert.Equal(rows.Select(static r => (r.Id, r.Day, string.Join('|', r.Tags))), one.As<Tagged>().ToList().Select(static r => (r.Id, r.Day, string.Join('|', r.Tags))));
        }

        // UUIDs are marked as Arrow marks them, and a frame without rows has its columns.
        using DataFrame<Item> none = DataFrame.From<Item>([]);
        Assert.Empty(none.ToArrow());
        using IArrowArrayStream empty = none.ToArrowStream();
        Assert.Equal("arrow.uuid", empty.Schema.GetFieldByName("Key").Metadata["ARROW:extension:name"]);
        using DataFrame again = DataFrame.FromArrow(empty.Schema, []);
        Assert.Equal(none.ColumnCount, again.ColumnCount);
    }

    /// <summary>The rows come as they are worked out: a source without an end is read no further than asked for.</summary>
    [Fact]
    public async Task AQuery_IsAStreamOfBatches()
    {
        SqlCatalog catalog = new();
        catalog.Add("numbers", Endless().AsQuery(null, batchRows: 100));
        catalog.Add("items", Items.AsQuery());
        using (IArrowArrayStream numbers = catalog.Query("SELECT value * 2 AS twice FROM numbers").ToArrowStream())
        {
            using RecordBatch first = await numbers.ReadNextRecordBatchAsync();
            Assert.Equal(("twice", 2), (numbers.Schema.FieldsList[0].Name, ((Int32Array)first.Column(0)).GetValue(1)));
        }
        using IArrowArrayStream items = catalog.Query("SELECT * FROM items ORDER BY Id").ToArrowStream();
        Assert.Equal("arrow.uuid", items.Schema.GetFieldByName("Key").Metadata["ARROW:extension:name"]);
        using DataFrame all = await DataFrame.FromArrowAsync(items);
        Assert.Equivalent(Items, all.As<Item>().ToList(), strict: true);

        static IEnumerable<int> Endless()
        {
            for (int i = 0; ; i++) yield return i < 10_000_000 ? i : throw new InvalidOperationException("Read on.");
        }
    }

    /// <summary>A buffer made of bare memory is another's to free: its values are copied. The schema's word on nulls gives way to the values.</summary>
    [Fact]
    public void BatchesOfBorrowedMemory_AreCopied()
    {
        int[] values = [1, 2, 3];
        PointerMemory memory = new(values);
        Schema schema = new([new Field("n", Int32Type.Default, false)], null);
        using RecordBatch batch = new(schema, [new Int32Array(new ArrayData(Int32Type.Default, 3, 1, 0, [new ArrowBuffer(new byte[] { 0b101 }), new ArrowBuffer(memory.Memory)]))], 3);
        using DataFrame frame = DataFrame.FromArrow(schema, [batch]);
        memory.Memory.Span.Clear();
        Assert.Equal([1, null, 3], frame.Column<int?>("n").ToList());
        Assert.Equal("n  int?", frame.Schema.ToString());
    }

    [Fact]
    public void WhatNoFrameTakes_IsRefusedByName()
    {
        Schema twice = new([new Field("n", Int32Type.Default, true), new Field("n", Int32Type.Default, true), new Field("", Int32Type.Default, true), new Field("n_1", Int32Type.Default, true)], null);
        Assert.Equal(["n", "n_2", "column3", "n_1"], DataFrame.FromArrow(twice, []).Schema.Select(static c => c.Name));
        using DataFrame numbers = DataFrame.From([1, 2]).AsUntyped();
        RecordBatch[] batches = numbers.ToArrow();
        Schema texts = new([new Field("value", StringType.Default, true)], null), named = new([new Field("n", Int32Type.Default, true)], null);
        Assert.Contains("'value' of batch 0 is of the type int32, in the schema of", Assert.Throws<ArgumentException>(() => DataFrame.FromArrow(texts, batches)).Message);
        Assert.Contains("is 'value', in the schema 'n'", Assert.Throws<ArgumentException>(() => DataFrame.FromArrow(named, batches)).Message);
        Assert.Contains("'v'", Assert.Throws<NotSupportedException>(() => DataFrame.FromArrow(new([new Field("v", new RunEndEncodedType(Int32Type.Default, Int32Type.Default), true)], null), [])).Message);
        foreach (RecordBatch batch in batches) batch.Dispose();
    }

    /// <summary>Memory a buffer only points into.</summary>
    private sealed class PointerMemory(int[] values) : System.Buffers.MemoryManager<byte>
    {
        private readonly byte[] _bytes = [.. values.SelectMany(BitConverter.GetBytes)];

        public override Span<byte> GetSpan() => _bytes;

        public override System.Buffers.MemoryHandle Pin(int elementIndex = 0) => _bytes.AsMemory(elementIndex).Pin();

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }
}
