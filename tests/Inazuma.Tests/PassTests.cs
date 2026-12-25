using System.Buffers;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.C;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Interop;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

/// <summary>
/// Results that are columns of a source as they come: pieces of the source's batches, sharing their memory, where a slice can hold
/// it, and copies where not; the same rows either way, whoever is disposed first.
/// </summary>
[Collection(nameof(MemoryTests))]
public sealed unsafe class PassTests
{
    private static bool Shares(RecordBatch result, List<RecordBatch> source) =>
        result.Arrays.Any(a => a.Data.Buffers.Length > 1 && !a.Data.Buffers[1].IsEmpty && source.Any(b => b.Arrays.Any(s => s.Data.Buffers.Length > 1 && s.Data.Buffers[1].Memory.Equals(a.Data.Buffers[1].Memory))));

    private static List<object?[]> Values(IEnumerable<RecordBatch> batches) =>
        [.. batches.SelectMany(static b => Enumerable.Range(0, b.Length).Select(i => (object?[])[.. Enumerable.Range(0, b.ColumnCount).Select(c => Tables.Value(b.Column(c), i))]))];

    // Awaited or waited for, by turns.
    private static void Read(IBatchStream stream, List<RecordBatch> results)
    {
        for (bool async = false; (async ? stream.ReadNextRecordBatchAsync().AsTask().GetAwaiter().GetResult() : stream.ReadNextRecordBatch()) is { } batch; async = !async) results.Add(batch);
    }

    [Fact]
    public void RandomScans_GiveTheSourcesRows_SharedWhereASliceHoldsThem()
    {
        List<string> wrong = [];
        long shared = 0, copied = 0, short_ = 0, sourceFirst = 0, withText = 0, views = 0;
        string[] names = [.. Tables.Schema.Fields.Select(static f => f.Name)];
        int[] lengths = [0, 1, 64, 65, 700, 2500, 6000];
        for (int round = 0; round < 600; round++)
        {
            Random random = new(31000000 + round);
            Row[] rows = [.. Enumerable.Range(0, lengths[random.Next(lengths.Length)]).Select(_ => Tables.Random(random, random.Next(3) * 0.3))];
            // Columns of the source in any order, some twice, under names of their own at times; or the scan itself.
            int[] picked = [.. Enumerable.Range(0, random.Next(1, 6)).Select(_ => random.Next(names.Length))];
            bool whole = random.Next(5) == 0;
            if (whole) picked = [.. Enumerable.Range(0, names.Length)];
            LogicalPlan plan = whole ? Scan() : Project(Scan(), [.. picked.Select((p, i) => (random.Next(2) == 0 && picked.Count(q => q == p) == 1 ? names[p] : $"c{i}", Col(names[p])))]);
            int block = random.Next(2) == 0 ? 64 : 128;
            EngineOptions options = new(block, BatchRows: random.Next(3) switch { 0 => 1, 1 => 256, _ => 65536 }, Threads: random.Next(3) switch { 0 => 1, 1 => 2, _ => 5 }, MorselRows: block << random.Next(3),
                PassRows: random.Next(3) switch { 0 => 1, 1 => 100, _ => 8192 });
            string What() => $"round {round}, {options}\n{IrOps.Format(plan)}";
            List<RecordBatch> source = Tables.Batches(random, rows), results = [];
            try
            {
                CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(new MemoryBatchSource("rows", source[0].Schema, source))], options);
                using (IBatchStream stream = query.Execute())
                {
                    Read(stream, results);
                }
                foreach (RecordBatch result in results)
                {
                    if (Shares(result, source)) shared++;
                    else copied++;
                    if (Tables.ViewsOver(result, source)) views++;
                    if (result.Length < options.BatchRows / 2) short_++;
                    foreach (IArrowArray column in result.Arrays)
                    {
                        // A piece says how many of its rows are null, and says it right.
                        if (column.Data.NullCount != Enumerable.Range(0, column.Length).Count(column.IsNull)) wrong.Add($"a column of {column.Length} rows says {column.Data.NullCount} nulls\n{What()}");
                    }
                }
                if (picked.Any(p => names[p] is "T" or "V")) withText++;
                // The table goes before the results, in half the rounds: what they share with it they hold.
                if (random.Next(2) == 0)
                {
                    foreach (RecordBatch batch in source) batch.Dispose();
                    source.Clear();
                    sourceFirst++;
                }
                Model model = Start(rows);
                model = new([.. picked.Select(p => model.Columns[p])], [.. model.Rows.Select(r => (object?[])[.. picked.Select(p => r[p])])]);
                // In any order, each read after others are gone.
                RecordBatch[] shuffled = [.. results];
                random.Shuffle(shuffled);
                Dictionary<RecordBatch, List<object?[]>> values = [];
                foreach (RecordBatch result in shuffled)
                {
                    values[result] = Values([result]);
                    result.Dispose();
                }
                if (Difference(model, [.. results.SelectMany(r => values[r])]) is { } difference) wrong.Add($"{difference}\n{What()}");
                results.Clear();
            }
            catch (Exception e)
            {
                wrong.Add($"{e}\n{What()}");
            }
            finally
            {
                foreach (RecordBatch batch in results) batch.Dispose();
                foreach (RecordBatch batch in source) batch.Dispose();
            }
        }
        if (wrong.Count > 0) Assert.Fail($"{wrong.Count} scans went wrong:\n{string.Join("\n\n", wrong.OrderBy(static w => w.Length).Take(5))}");
        Assert.True(shared > 500 && copied > 500 && short_ > 100 && sourceFirst > 100 && withText > 100 && views > 100,
            $"{shared} batches shared, {copied} copied, {short_} short, the table disposed first {sourceFirst} times, {withText} scans with strings, {views} batches of views over strings with offsets");
    }

    /// <summary>Whole batches of the source are the result's, cut at the morsels; what a slice cannot hold alive is copied.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void PiecesAreTheSourcesBatches_FromPassRowsOn(int threads)
    {
        Row[] rows = [.. Enumerable.Range(0, 30_000).Select(static i => new Row(i, i, null, null, null, null, i % 7 == 0 ? null : $"a text of row {i}, long", null, null, null, null, null))];
        using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch all = builder.ExportBatch();
        // Batches of 10,000, 100 (under the least rows handed on), 12,000, 7,900.
        int[] cuts = [10_000, 100, 12_000, 7_900];
        List<RecordBatch> source = [];
        for (int c = 0, at = 0; c < cuts.Length; at += cuts[c++]) source.Add(Kaminari.Sazanami.Arrow.Compute.ArrowBatches.SliceShared(all.Schema, [.. all.Arrays], at, cuts[c]));
        try
        {
            CompiledQuery query = CompiledQuery.Create(Project(Scan(), ("T", Col("T")), ("I", Col("I"))), [SourceBinding.NewTable(new MemoryBatchSource("rows", all.Schema, source))], new(Threads: threads, MorselRows: 8192));
            List<RecordBatch> results = [];
            using (IBatchStream stream = query.Execute())
            {
                while (stream.ReadNextRecordBatch() is { } batch) results.Add(batch);
            }
            try
            {
                // 8192 handed on; 1808 and 100 copied together, a batch of their own before the next piece; 8192 handed on; 3808 copied, then
                // 7900 more: under the least rows, so put together with them.
                Assert.Equal([8192, 1908, 8192, 11_708], results.Select(static r => r.Length));
                Assert.Equal([true, false, true, false], results.Select(r => Shares(r, source)));
                Assert.Equal([0, 0, 10_100, 0], results.Select(static r => r.Column(1).Data.Offset));
                List<object?[]> values = Values(results);
                Assert.Equal(rows.Select(static r => ((object?)r.T, (object?)r.I)), values.Select(static v => (v[0], v[1])));
            }
            finally
            {
                foreach (RecordBatch batch in results) batch.Dispose();
            }
        }
        finally
        {
            foreach (RecordBatch batch in source) batch.Dispose();
        }
    }

    /// <summary>
    /// Strings with offsets where the result has views: a piece's views are its own, over the bytes of the source's batch, which starts
    /// at a row of its buffers that is no multiple of eight and has nulls here and there; rows under the least handed on are copied;
    /// the same rows either way, read after the source went.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void StringsWithOffsets_AreViewsOverTheSourcesBytes(int threads)
    {
        Row[] rows = [.. Enumerable.Range(0, 30_005).Select(static i => new Row(i, i, null, null, null, null, i % 7 == 0 ? null : $"a text of row {i}, long", i % 5 == 0 ? null : $"v{i % 13}", null, null, null, null))];
        using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch views = builder.ExportBatch();
        using RecordBatch all = Tables.WithOffsets(views, "T", "V");
        // From row 5 on: batches of 10,000, 100 (under the least rows handed on), 12,000, 7,900.
        int[] cuts = [10_000, 100, 12_000, 7_900];
        List<RecordBatch> source = [];
        for (int c = 0, at = 5; c < cuts.Length; at += cuts[c++]) source.Add(Kaminari.Sazanami.Arrow.Compute.ArrowBatches.SliceShared(all.Schema, [.. all.Arrays], at, cuts[c]));
        List<RecordBatch> results = [];
        try
        {
            CompiledQuery query = CompiledQuery.Create(Project(Scan(), ("T", Col("T")), ("I", Col("I")), ("V", Col("V"))), [SourceBinding.NewTable(new MemoryBatchSource("rows", all.Schema, source))], new(Threads: threads, MorselRows: 8192));
            using (IBatchStream stream = query.Execute())
            {
                while (stream.ReadNextRecordBatch() is { } batch) results.Add(batch);
            }
            // As where every column is the result's as it lies: 8192 handed on; 1808 and 100 copied together; 8192 handed on; the rest copied.
            Assert.Equal([8192, 1908, 8192, 11_708], results.Select(static r => r.Length));
            Assert.Equal([true, false, true, false], results.Select(r => Tables.ViewsOver(r, source)));
            Assert.Equal([5, 0, 10_105, 0], results.Select(static r => r.Column(1).Data.Offset));
            foreach (RecordBatch piece in (RecordBatch[])[results[0], results[2]])
            {
                foreach (int text in (int[])[0, 2])
                {
                    // Views from row 0 of buffers of their own (the views, the validity), the bytes the source's.
                    ArrayData made = piece.Column(text).Data;
                    Assert.IsType<StringViewType>(made.DataType);
                    Assert.Equal((0, 8192 * 16, 8192 / 8), (made.Offset, made.Buffers[1].Length, made.Buffers[0].Length));
                    Assert.True(made.Buffers[2].Memory.Equals(all.Column(text == 0 ? "T" : "V").Data.Buffers[2].Memory));
                    Assert.Equal(Enumerable.Range(0, piece.Length).Count(piece.Column(text).IsNull), made.NullCount);
                }
            }
            foreach (RecordBatch batch in source) batch.Dispose();
            source.Clear();
            Assert.Equal(rows.Skip(5).Select(static r => ((object?)r.T, (object?)r.I, (object?)r.V)), Values(results).Select(static v => (v[0], v[1], v[2])));
        }
        finally
        {
            foreach (RecordBatch batch in results) batch.Dispose();
            foreach (RecordBatch batch in source) batch.Dispose();
        }
    }

    /// <summary>
    /// Batches of few rows and of many, by turns, their strings with offsets: one item of work copies the short ones and makes views
    /// for the others, each a piece over its batch's bytes between the copies, in the order of the rows.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void BatchesCopiedAndLaidOutAsViews_OfOneItem_ComeInTheirOrder(int threads)
    {
        int[] sizes = [.. Enumerable.Range(0, 60).Select(static b => (b % 6) switch { 0 => 100, 1 => 600, 2 => 50, 3 => 700, 4 => 30, _ => 128 })];
        Row[] rows = [.. Enumerable.Range(0, sizes.Sum()).Select(static i => new Row(i, i, null, null, null, null, i % 7 == 0 ? null : $"a text of row {i}, long", null, null, null, null, null))];
        using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch views = builder.ExportBatch();
        using RecordBatch all = Tables.WithOffsets(views, "T");
        List<RecordBatch> source = [], results = [];
        for (int b = 0, at = 0; b < sizes.Length; at += sizes[b++]) source.Add(Kaminari.Sazanami.Arrow.Compute.ArrowBatches.SliceShared(all.Schema, [.. all.Arrays], at, sizes[b]));
        try
        {
            WorkWatch work = new();
            CompiledQuery query = CompiledQuery.Create(Project(Scan(), ("T", Col("T")), ("I", Col("I"))), [SourceBinding.NewTable(new MemoryBatchSource("rows", all.Schema, source))],
                new(BlockRows: 64, BatchRows: 256, Threads: threads, MorselRows: 2048, PassRows: 512) { Work = work });
            using (IBatchStream stream = query.Execute())
            {
                Read(stream, results);
            }
            Assert.Equal(rows.Select(static r => ((object?)r.T, (object?)r.I)), Values(results).Select(static v => (v[0], v[1])));
            // A batch is looked at from half a batch of the result on (128 rows, fewer than PassRows): thirty of them, each as it lies.
            int[] starts = [.. sizes.Select((size, b) => (size, At: sizes.Take(b).Sum())).Where(static s => s.size >= 128).Select(static s => s.At)];
            Assert.Equal(starts, results.Where(r => Tables.ViewsOver(r, source)).Select(static r => r.Column(1).Data.Offset));
            if (threads > 1) Assert.True(work.Morsels == 60 && work.Items is >= 9 and <= 20 && work.MostRows is > 1024 and <= 2048, $"{work.Morsels} morsels in {work.Items} items, of up to {work.MostRows} rows");
        }
        finally
        {
            foreach (RecordBatch batch in results) batch.Dispose();
            foreach (RecordBatch batch in source) batch.Dispose();
        }
    }

    // A source that makes a batch of its own for every read, in native memory the batch owns.
    private sealed class MadeSource(int batches, int rows) : IBatchSource
    {
        public string Name => "rows";

        public LogicalSchema Schema => Tables.Schema;

        public IBatchStream Open(IReadOnlyList<int> columns) => new Stream(batches, rows, columns);

        private static readonly Schema s_all = All();

        private static Schema All()
        {
            using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> builder = new();
            builder.AppendRange([OfNumber(0)]);
            using RecordBatch one = builder.ExportBatch();
            return one.Schema;
        }

        private sealed class Stream(int batches, int rows, IReadOnlyList<int> columns) : IBatchStream
        {
            private int _next;

            public Schema Schema { get; } = new([.. columns.Select(static c => s_all.GetFieldByIndex(c))], null);

            public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

            public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
            {
                if (_next >= batches) return null;
                using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> builder = new();
                builder.AppendRange([.. Enumerable.Range(_next++ * rows, rows).Select(OfNumber)]);
                using RecordBatch all = builder.ExportBatch();
                return Kaminari.Sazanami.Arrow.Compute.ArrowBatches.SliceShared(Schema, [.. columns.Select(all.Column)], 0, rows);
            }

            public void Dispose()
            {
            }
        }
    }

    /// <summary>
    /// What read a batch lets go of it when its rows are done with, though it is kept to read another: once the rows are read, the
    /// batches of a source that made them for the reads are gone, while the stream is still open.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void BatchesDoneWith_AreLetGoOf_WhileTheStreamIsOpen(int threads)
    {
        long before = NativeMemoryOwner.Live;
        LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.NotEq, Col("I"), Int(7))), ("I", Col("I")));
        using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(new MadeSource(300, 50))], new(BlockRows: 64, Threads: threads, MorselRows: 1024)).Execute();
        long rows = 0;
        while (stream.ReadNextRecordBatch() is { } batch)
        {
            rows += batch.Length;
            batch.Dispose();
        }
        Assert.Equal(14_999, rows);
        Assert.Equal(before, NativeMemoryOwner.Live);
    }

    /// <summary>A read cancelled while morsels of few rows are read and not yet given to a thread lets go of them with the rest: nothing stays allocated, without a collection.</summary>
    [Fact]
    public void ACancelledRead_WithMorselsNotYetGiven_LeavesNothing()
    {
        long before = NativeMemoryOwner.Live;
        Row[] rows = [.. Enumerable.Range(0, 10_000).Select(static i => new Row(i, i, null, null, null, null, $"a text of row {i}, long", null, null, null, null, null))];
        using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        RecordBatch all = builder.ExportBatch();
        List<RecordBatch> source = [.. Enumerable.Range(0, 200).Select(b => Kaminari.Sazanami.Arrow.Compute.ArrowBatches.SliceShared(all.Schema, [.. all.Arrays], 50 * b, 50))];
        all.Dispose();
        using CancellationTokenSource cancelled = new();
        // The thirtieth batch is asked for while those before it wait to fill an item of 4096 rows.
        Counting counting = new(new MemoryBatchSource("rows", source[0].Schema, source), times: 1) { CancelsAt = 30, Cancelled = cancelled };
        LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.NotEq, Col("I"), Int(7))), ("T", Col("T")), ("I", Col("I")));
        using (IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(counting)], new(BlockRows: 64, Threads: 4, MorselRows: 4096)).Execute())
        {
            Assert.ThrowsAny<OperationCanceledException>(() =>
            {
                while (stream.ReadNextRecordBatch(cancelled.Token) is { } batch) batch.Dispose();
            });
            Assert.Equal(29, counting.Read);
        }
        foreach (RecordBatch batch in source) batch.Dispose();
        Assert.Equal(before, NativeMemoryOwner.Live);
    }

    /// <summary>
    /// A batch whose offsets name bytes its data does not have, between batches that are right: the query fails with it by name,
    /// whoever makes the views, after the rows before it or with none of them; nothing is left held.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void OffsetsOutsideTheData_FailTheQuery(int threads)
    {
        Schema schema = new([new Field("T", StringType.Default, true)], null);
        // 20,000 strings of three bytes each; of the second batch the data ends after 100 of them.
        RecordBatch Batch(int bytes)
        {
            byte[] offsets = new byte[20_001 * sizeof(int)];
            Span<int> starts = MemoryMarshal.Cast<byte, int>(offsets);
            for (int i = 0; i < starts.Length; i++) starts[i] = 3 * i;
            byte[] data = new byte[bytes];
            data.AsSpan().Fill((byte)'t');
            return new(schema, [new StringArray(new ArrayData(StringType.Default, 20_000, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(offsets), new ArrowBuffer(data)]))], 20_000);
        }
        List<RecordBatch> source = [Batch(60_000), Batch(300), Batch(60_000)];
        long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes, given = 0;
        try
        {
            MemoryBatchSource rows = new("rows", schema, source);
            CompiledQuery query = CompiledQuery.Create(Scan(rows.Schema), [SourceBinding.NewTable(rows)], new(Threads: threads, MorselRows: 8192));
            using (IBatchStream stream = query.Execute())
            {
                InvalidDataException failure = Assert.Throws<InvalidDataException>(() =>
                {
                    while (stream.ReadNextRecordBatch() is { } batch)
                    {
                        given += batch.Length;
                        batch.Dispose();
                    }
                });
                Assert.Contains("outside its data buffer of 300 bytes", failure.Message);
            }
            Assert.InRange(given, 0, 20_000);
        }
        finally
        {
            foreach (RecordBatch batch in source) batch.Dispose();
        }
        Assert.Equal(before, Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes);
    }

    // Native memory that nobody counts references of: written over when its batch is disposed, as an owner that frees it would leave it.
    private sealed class Foreign(int bytes) : MemoryManager<byte>
    {
        public readonly byte* Pointer = (byte*)NativeMemory.AllocZeroed((nuint)bytes);

        public override Span<byte> GetSpan() => new(Pointer, bytes);

        public override MemoryHandle Pin(int elementIndex = 0) => new(Pointer + elementIndex);

        public override void Unpin()
        {
        }

        public void Poison() => GetSpan().Fill(0xDD);

        protected override void Dispose(bool disposing)
        {
        }
    }

    private sealed class ForeignBatch(Schema schema, IArrowArray[] columns, int length, Foreign[] memory) : RecordBatch(schema, columns, length)
    {
        protected override void Dispose(bool disposing)
        {
            base.Dispose(disposing);
            foreach (Foreign m in memory) m.Poison();
        }
    }

    private sealed class ForeignSource(List<long[]> batches, List<Foreign> made) : IBatchSource
    {
        private static readonly Schema s_schema = new([new Field("L", Int64Type.Default, true)], null);

        public string Name => "rows";

        public LogicalSchema Schema { get; } = new MemoryBatchSource("rows", s_schema, []).Schema;

        public IBatchStream Open(IReadOnlyList<int> columns) => new Stream(batches, made);

        private sealed class Stream(List<long[]> batches, List<Foreign> made) : IBatchStream
        {
            private int _next;

            public Schema Schema => s_schema;

            public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

            public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
            {
                if (_next >= batches.Count) return null;
                long[] values = batches[_next++];
                Foreign memory = new(values.Length * sizeof(long));
                made.Add(memory);
                values.CopyTo(MemoryMarshal.Cast<byte, long>(memory.GetSpan()));
                // The public constructor: an alias of the memory, with no one to tell when it goes.
                Int64Array column = new(new ArrowBuffer(memory.Memory), ArrowBuffer.Empty, values.Length, 0, 0);
                return new ForeignBatch(s_schema, [column], values.Length, [memory]);
            }

            public void Dispose()
            {
            }
        }
    }

    /// <summary>A source whose memory no slice holds: its rows are copied, and right after it took the memory back.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void MemoryNoSliceHolds_IsCopied(int threads)
    {
        List<long[]> batches = [.. Enumerable.Range(0, 6).Select(static b => (long[])[.. Enumerable.Range(0, 20_000).Select(i => (long)b * 100_000 + i)])];
        List<Foreign> made = [];
        try
        {
            LogicalSchema schema = new ForeignSource(batches, made).Schema;
            CompiledQuery query = CompiledQuery.Create(Scan(schema), [SourceBinding.NewTable(new ForeignSource(batches, made))], new(Threads: threads, MorselRows: 8192));
            List<RecordBatch> results = [];
            using (IBatchStream stream = query.Execute())
            {
                while (stream.ReadNextRecordBatch() is { } batch) results.Add(batch);
            }
            Assert.Equal(6, made.Count);
            foreach (Foreign memory in made) Assert.Equal(0xDD, memory.Pointer[0]); // every batch was given back
            Assert.Equal(batches.SelectMany(static b => b), results.SelectMany(static r => ((Int64Array)r.Column(0)).Values.ToArray()));
            foreach (RecordBatch batch in results) batch.Dispose();
        }
        finally
        {
            foreach (Foreign memory in made) NativeMemory.Free(memory.Pointer);
        }
    }

    /// <summary>Whatever is left when a read is given up (pieces not taken, the piece that waits, the source's batch), nothing stays allocated: without a collection.</summary>
    [Theory]
    [InlineData(1, 0)]
    [InlineData(4, 0)]
    [InlineData(4, 3)]
    [InlineData(1, 3)]
    public void AnAbandonedRead_LeavesNothing(int threads, int dictionaryEvery)
    {
        // (The views and the validity made for a piece are blocks of the pool, which no batch's owner counts: the ledger does.)
        long before = NativeMemoryOwner.Live, bytes = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes;
        Row[] rows = [.. Enumerable.Range(0, 20_480).Select(static i => new Row(i, i, null, null, null, null, $"a text of row {i}, long", i % 3 == 0 ? null : "v", null, null, null, null))];
        List<RecordBatch> source = [];
        // Batches of two morsels: the piece of a copied batch's last one is a batch of the result, read while the next piece waits to be handed on.
        for (int at = 0, b = 0; at < rows.Length; at += 2048, b++)
        {
            using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> builder = new();
            builder.AppendRange(rows.AsSpan(at, 2048));
            RecordBatch batch = builder.ExportBatch();
            if (dictionaryEvery > 0 && b % dictionaryEvery == 1)
            {
                // A batch with its strings in another layout: its pieces get views of their own, made by the threads, between pieces handed on as they lie.
                int text = batch.Schema.GetFieldIndex(nameof(Row.T));
                IArrowArray[] columns = [.. batch.Arrays];
                using IArrowArray offsets = new Kaminari.Sazanami.Arrow.Compute.RelayoutConversion(StringType.Default).Convert(columns[text]);
                columns[text] = offsets;
                using (batch) source.Add(Kaminari.Sazanami.Arrow.Compute.ArrowBatches.SliceShared(batch.Schema, columns, 0, batch.Length));
            }
            else source.Add(batch);
        }
        for (int taken = 0; taken < 8; taken++)
        {
            CompiledQuery query = CompiledQuery.Create(Project(Scan(), ("T", Col("T")), ("V", Col("V")), ("L", Col("L"))), [SourceBinding.NewTable(new MemoryBatchSource("rows", source[0].Schema, source))],
                new(Threads: threads, BlockRows: 256, MorselRows: 1024, BatchRows: 2048, PassRows: 512));
            using IBatchStream stream = query.Execute();
            for (int t = 0; t < taken; t++) stream.ReadNextRecordBatch()!.Dispose();
        }
        foreach (RecordBatch batch in source) batch.Dispose();
        Assert.Equal(before, NativeMemoryOwner.Live);
        Assert.Equal(bytes, Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes);
    }

    /// <summary>A piece of the source starts at a row of its buffers and has part of their nulls: it crosses the C data interface and the IPC format as its rows.</summary>
    [Fact]
    public void PiecesOfTheSource_CrossTheCInterfaceAndIpc()
    {
        Random random = new(5);
        Row[] rows = [.. Enumerable.Range(0, 5000).Select(_ => Tables.Random(random, 0.3))];
        using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch all = builder.ExportBatch();
        CompiledQuery query = CompiledQuery.Create(Scan(), [SourceBinding.NewTable(new MemoryBatchSource("rows", all.Schema, [all]))], new(Threads: 2, BlockRows: 256, MorselRows: 1024, PassRows: 512));
        List<object?[]> viaC = [], viaIpc = [];
        using MemoryStream file = new();
        int pieces = 0;
        using (IBatchStream stream = query.Execute())
        {
            using ArrowStreamWriter writer = new(file, stream.Schema, leaveOpen: true);
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    if (batch.Column(0).Data.Offset > 0) pieces++;
                    writer.WriteRecordBatch(batch);
                    CArrowArray* exported = CArrowArray.Create();
                    try
                    {
                        ArrowCExport.ExportRecordBatch(batch, exported);
                        using RecordBatch imported = ArrowCImport.ImportRecordBatch(exported, batch.Schema);
                        viaC.AddRange(Values([imported]));
                    }
                    finally
                    {
                        CArrowArray.Free(exported);
                    }
                }
            }
            writer.WriteEnd();
        }
        Assert.Equal(4, pieces);
        file.Position = 0;
        using (ArrowStreamReader reader = new(file))
        {
            while (reader.ReadNextRecordBatch() is { } batch)
            {
                using (batch) viaIpc.AddRange(Values([batch]));
            }
        }
        Model model = Start(rows);
        Assert.Null(Difference(model, viaC));
        Assert.Null(Difference(model, viaIpc));
    }
}
