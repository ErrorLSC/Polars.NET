using System.Buffers;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// <see cref="ParquetWriter"/> owning its batches (<see cref="BatchOwnership.Writer"/>): the file is the one
/// the caller's batches give, whatever the threads (row groups encoded side by side); every batch is disposed once,
/// after its rows are encoded, also when writing fails; row groups by bytes count the rows' logical Arrow bytes.
/// </summary>
public sealed class ParquetWriterOwnershipTests
{
    [UnsafeAccessor(UnsafeAccessorKind.Constructor)]
    private static extern ArrowBuffer OwnedBuffer(IMemoryOwner<byte> owner);

    /// <summary>Memory that counts its disposals and is overwritten when disposed (a read after it shows in the file).</summary>
    private sealed class Watched(byte[] bytes, Tracker tracker) : IMemoryOwner<byte>
    {
        private int _disposals;

        public Memory<byte> Memory => bytes;

        public void Dispose()
        {
            if (Interlocked.Increment(ref _disposals) == 1) bytes.AsSpan().Fill(0xCC);
            tracker.Disposed(_disposals);
        }
    }

    /// <summary>The buffers handed out and how often they were disposed.</summary>
    private sealed class Tracker
    {
        private int _buffers, _disposed, _twice;

        public int Buffers => Volatile.Read(ref _buffers);

        public int DisposedOnce => Volatile.Read(ref _disposed);

        public int DisposedTwice => Volatile.Read(ref _twice);

        public ArrowBuffer Watch(ArrowBuffer buffer)
        {
            Interlocked.Increment(ref _buffers);
            return OwnedBuffer(new Watched(buffer.Span.ToArray(), this));
        }

        public void Disposed(int times)
        {
            if (times == 1) Interlocked.Increment(ref _disposed);
            else Interlocked.Increment(ref _twice);
        }

        /// <summary>A copy of the batch over watched memory (every buffer, children and dictionaries included).</summary>
        public RecordBatch Copy(RecordBatch batch) =>
            new(batch.Schema, [.. Enumerable.Range(0, batch.ColumnCount).Select(c => ArrowArrayFactory.BuildArray(Copy(batch.Column(c).Data)))], batch.Length);

        private ArrayData Copy(ArrayData data) => new(data.DataType, data.Length, data.NullCount, data.Offset,
            [.. (data.Buffers ?? []).Select(Watch)], [.. (data.Children ?? []).Select(Copy)], data.Dictionary is { } dictionary ? Copy(dictionary) : null);

        public void AssertEachDisposedOnce()
        {
            Assert.Equal(0, DisposedTwice);
            Assert.Equal(Buffers, DisposedOnce);
        }
    }

    private static byte[] Written(IEnumerable<RecordBatch> batches, Apache.Arrow.Schema schema, ParquetWriteOptions options)
    {
        using var stream = new MemoryStream();
        ParquetWriter.Write(stream, schema, batches, options with { LeaveOpen = true });
        return stream.ToArray();
    }

    /// <summary>Uneven batches (a short one, then 3001 rows each) of the batch, as slices.</summary>
    private static RecordBatch[] Uneven(RecordBatch batch)
    {
        int n = batch.Length;
        return [batch.Slice(0, 777), .. Enumerable.Range(0, (n - 777 + 3000) / 3001).Select(k => batch.Slice(777 + k * 3001, Math.Min(3001, n - 777 - k * 3001)))];
    }

    [Theory]
    [MemberData(nameof(Layouts))]
    public void RowsOfABatch_WriteTheFileTheirSlicesWrite(string layout)
    {
        RecordBatch batch = layout.StartsWith("flat") ? ParquetWriteData.Wide(81, 24_000) : ParquetNestedData.Batch(82, 12_000).Batch;
        var options = new ParquetWriteOptions { RowGroupRows = 4000, DataPageRows = 1500, MaxDegreeOfParallelism = 4, BatchOwnership = BatchOwnership.Caller, LeaveOpen = true };
        (int Start, int Count)[] ranges = [(0, 777), (777, 3001), (3778, 1), (3779, 0), (3779, batch.Length - 3779)];

        using var sliced = new MemoryStream();
        using (ParquetWriter writer = ParquetWriter.Create(sliced, batch.Schema, options))
        {
            foreach (var (start, count) in ranges) writer.Write(batch.Slice(start, count));
            writer.Complete();
        }
        using var ranged = new MemoryStream();
        using (ParquetWriter writer = ParquetWriter.Create(ranged, batch.Schema, options))
        {
            foreach (var (start, count) in ranges) writer.Write(batch, start, count);
            writer.Complete();
        }
        Assert.Equal(sliced.ToArray(), ranged.ToArray());
    }

    [Fact]
    public void RowsOfABatch_AreCheckedForNulls_OnlyThemselves()
    {
        var schema = new Apache.Arrow.Schema([new Field("v", Int32Type.Default, nullable: false)], null);
        var values = new Int32Array.Builder().Append(1).AppendNull().Append(3).Append(4).Build();
        using var batch = new RecordBatch(schema, [values], 4);
        using var stream = new MemoryStream();
        using ParquetWriter writer = ParquetWriter.Create(stream, schema, new ParquetWriteOptions { BatchOwnership = BatchOwnership.Caller, LeaveOpen = true });
        writer.Write(batch, 2, 2); // row 1 (null) is not among them
        Assert.Contains("row 1", Assert.Throws<ArgumentException>(() => writer.Write(batch, 0, 3)).Message);
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Write(batch, 3, 2));
    }

    public static TheoryData<string> Layouts() => ["flat_v1", "flat_v2_zstd", "flat_columns", "nested", "nested_v2_small", "nested_many_groups"];

    [Theory]
    [MemberData(nameof(Layouts))]
    public void TheFile_IsTheCallersFile_WhateverTheThreads_EachBatchDisposedOnce(string layout)
    {
        RecordBatch wide = ParquetWriteData.Wide(81, 24_000);
        var (nested, _) = ParquetNestedData.Batch(82, 12_000);
        (RecordBatch batch, ParquetWriteOptions options) = layout switch
        {
            "flat_v1" => (wide, new ParquetWriteOptions { RowGroupRows = 9000, DataPageRows = 3000 }),
            "flat_v2_zstd" => (wide, new ParquetWriteOptions { DataPageVersion = ParquetPageVersion.V2, Compression = new ZstandardCompression(), DataPageBytes = 20_000 }),
            "flat_columns" => (wide, new ParquetWriteOptions
            {
                RowGroupRows = 4_000,
                Columns = new Dictionary<string, ParquetColumnOptions>
                {
                    ["i64"] = new() { Encoding = ParquetValueEncoding.DeltaBinaryPacked, BloomFilter = new() },
                    ["str"] = new() { Encoding = ParquetValueEncoding.DeltaByteArray, BloomFilter = new() { DistinctValues = 100 } },
                    ["f64"] = new() { Encoding = ParquetValueEncoding.ByteStreamSplit, Dictionary = false },
                },
            }),
            "nested" => (nested, new ParquetWriteOptions { RowGroupRows = 4000 }),
            "nested_v2_small" => (nested, new ParquetWriteOptions { DataPageVersion = ParquetPageVersion.V2, DataPageRows = 300, DataPageBytes = 8000 }),
            _ => (nested, new ParquetWriteOptions { RowGroupRows = 700 }), // row groups shorter than batches, many in flight
        };
        RecordBatch[] slices = Uneven(batch);
        byte[] expected = Written(slices, batch.Schema, options with { MaxDegreeOfParallelism = 1 });
        foreach (int threads in (int[])[1, 2, 3, 16])
        {
            var tracker = new Tracker();
            RecordBatch[] owned = [.. slices.Select(tracker.Copy)];
            byte[] written = Written(owned, batch.Schema, options with { MaxDegreeOfParallelism = threads, BatchOwnership = BatchOwnership.Writer });
            Assert.True(expected.AsSpan().SequenceEqual(written), $"{layout}: {threads} threads owning the batches write another file ({written.Length} bytes against {expected.Length})");
            tracker.AssertEachDisposedOnce();
        }
    }

    [Fact]
    public void RowGroups_AreEncodedSideBySide_AtMostSoManyAtOnce()
    {
        var (nested, _) = ParquetNestedData.Batch(83, 12_000);
        var tracker = new Tracker();
        var options = new ParquetWriteOptions { RowGroupRows = 500, MaxDegreeOfParallelism = 8, BatchOwnership = BatchOwnership.Writer, LeaveOpen = true };
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, nested.Schema, options))
        {
            foreach (RecordBatch batch in Uneven(nested)) writer.Write(tracker.Copy(batch));
            writer.Complete();
            Assert.InRange(writer.PeakRowGroupsInFlight, 2, writer.MaxRowGroupsInFlight);
        }
        tracker.AssertEachDisposedOnce();
        using var file = ParquetFile.Open(new MemoryStream(stream.ToArray()));
        Assert.Equal(24, file.Metadata.RowGroups.Count);
    }

    /// <summary>
    /// Row groups blocking calls opened, finished by an asynchronous call: their lanes are run by the asynchronous waiter
    /// as by a blocking one, whether it waits for the group's chunks or for the rows waiting for encoders to go down
    /// (held by their bytes: then every call after the first is asynchronous; with <paramref name="allAsync"/> the
    /// first too). Here no helper of the pool ever runs one (the budget the writer shares is kept busy by others), as
    /// when a lane's pump finds no thread of the budget free: the waiters run every lane themselves.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task RowGroupsBlockingCallsOpened_AreFinishedByAsyncCalls(bool heldByBytes, bool allAsync)
    {
        var (nested, _) = ParquetNestedData.Batch(85, 12_000);
        RecordBatch[] slices = Uneven(nested);
        var budget = new WorkBudget(2);
        var options = new ParquetWriteOptions
        {
            RowGroupRows = 2500, MaxDegreeOfParallelism = 2, LeaveOpen = true, BatchOwnership = BatchOwnership.Writer, SharedBudget = budget,
            InFlightBytes = heldByBytes ? 1 : new ParquetWriteOptions().InFlightBytes,
        };
        byte[] expected = Written(slices, nested.Schema, options with { MaxDegreeOfParallelism = 1, BatchOwnership = BatchOwnership.Caller, SharedBudget = null });
        var tracker = new Tracker();
        using var stream = new MemoryStream();
        budget.Enter();
        budget.Enter(); // the other writers' threads: no helper starts
        try
        {
            var writer = ParquetWriter.Create(stream, nested.Schema, options);
            for (int b = 0; b < slices.Length; b++)
            {
                if (allAsync || heldByBytes && b > 0) await Within(writer.WriteAsync(tracker.Copy(slices[b])).AsTask(), $"writing batch {b}");
                else writer.Write(tracker.Copy(slices[b]));
            }
            await Within(writer.CompleteAsync().AsTask(), "completing");
            await writer.DisposeAsync();
        }
        finally
        {
            budget.Exit();
            budget.Exit();
        }
        Assert.True(expected.AsSpan().SequenceEqual(stream.ToArray()), "another file");
        tracker.AssertEachDisposedOnce();

        static async Task Within(Task call, string what)
        {
            if (await Task.WhenAny(call, Task.Delay(TimeSpan.FromSeconds(20))) != call)
                Assert.Fail($"{what}: the asynchronous call waits for lanes no one runs");
            await call;
        }
    }

    /// <summary>
    /// Asynchronous calls waiting while a helper of the pool holds a lane (one thread of the budget free: the caller
    /// runs the lanes no one is at, then waits for the helper's) are woken by the helper, with no polling: for the
    /// group's chunks, or for the rows waiting for encoders to go down (held by their bytes). Some wait on a lane must
    /// not have completed at once (<see cref="ParquetWriter.AsyncLaneWaits"/>), else the test proves nothing; the file
    /// is the caller's all the same. Blocking calls under the same budget are the control.
    /// </summary>
    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public async Task AsyncCallsWaitingForAHelper_AreWokenByIt(bool heldByBytes, bool useAsync)
    {
        var (nested, _) = ParquetNestedData.Batch(85, 12_000);
        RecordBatch[] slices = Uneven(nested);
        var options = new ParquetWriteOptions
        {
            RowGroupRows = 2500, MaxDegreeOfParallelism = 2, LeaveOpen = true, BatchOwnership = BatchOwnership.Writer,
            InFlightBytes = heldByBytes ? 1 : new ParquetWriteOptions().InFlightBytes,
        };
        byte[] expected = Written(slices, nested.Schema, options with { MaxDegreeOfParallelism = 1, BatchOwnership = BatchOwnership.Caller });
        int waited = 0;
        for (int round = 0; round < 10; round++)
        {
            var budget = new WorkBudget(2);
            var tracker = new Tracker();
            using var stream = new MemoryStream();
            budget.Enter(); // another writer's thread: one left for a helper
            try
            {
                var writer = ParquetWriter.Create(stream, nested.Schema, options with { SharedBudget = budget });
                for (int b = 0; b < slices.Length; b++)
                {
                    if (useAsync) await Within(writer.WriteAsync(tracker.Copy(slices[b])), $"round {round}, writing batch {b}");
                    else writer.Write(tracker.Copy(slices[b]));
                }
                if (useAsync) await Within(writer.CompleteAsync(), $"round {round}, completing");
                else writer.Complete();
                waited += writer.AsyncLaneWaits;
                await writer.DisposeAsync();
            }
            finally
            {
                budget.Exit();
            }
            byte[] got = stream.ToArray();
            Assert.True(expected.AsSpan().SequenceEqual(got), $"round {round}: another file ({got.Length} bytes against {expected.Length}, first difference at {expected.AsSpan().CommonPrefixLength(got)})");
            tracker.AssertEachDisposedOnce();
        }
        if (useAsync) Assert.True(waited > 0, "no asynchronous wait on a lane was left to a helper: the test proves nothing");

        static async Task Within(ValueTask call, string what)
        {
            Task task = call.AsTask();
            if (await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(20))) != task)
                Assert.Fail($"{what}: the asynchronous call waits for a helper that never wakes it");
            await task;
        }
    }

    /// <summary>
    /// Owned batches written both ways (every row group encoded by work items, driven by waiters of either way; a group
    /// takes the rows of calls of either way) write the caller's file, each batch disposed once.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task CallsBothWays_WriteTheCallersFile(int firstAsync)
    {
        var (nested, _) = ParquetNestedData.Batch(84, 12_000);
        var options = new ParquetWriteOptions { RowGroupRows = 2500, MaxDegreeOfParallelism = 4, LeaveOpen = true };
        RecordBatch[] slices = Uneven(nested);
        byte[] expected = Written(slices, nested.Schema, options with { MaxDegreeOfParallelism = 1 });
        var tracker = new Tracker();
        using var stream = new MemoryStream();
        await using (var writer = ParquetWriter.Create(stream, nested.Schema, options with { BatchOwnership = BatchOwnership.Writer }))
        {
            for (int b = 0; b < slices.Length; b++)
            {
                RecordBatch copy = tracker.Copy(slices[b]);
                if ((b + firstAsync) % 2 == 1) await writer.WriteAsync(copy);
                else writer.Write(copy);
            }
            if (firstAsync == 1) await writer.CompleteAsync();
            else writer.Complete();
        }
        Assert.True(expected.AsSpan().SequenceEqual(stream.ToArray()), "both ways write another file");
        tracker.AssertEachDisposedOnce();
    }

    /// <summary>
    /// Rows wait for the encoders within their bytes (one segment at least goes): with a budget of one byte, no more
    /// than one batch's rows are ever handed over and not encoded; the file is the caller's all the same.
    /// </summary>
    [Fact]
    public void RowsWaitingForEncoders_StayWithinTheirBytes_OneSegmentAtLeast()
    {
        var (nested, _) = ParquetNestedData.Batch(88, 12_000);
        var tracker = new Tracker();
        // One row group (nothing else holds the writer back), the batches copied beforehand: they come faster than
        // they are encoded.
        var options = new ParquetWriteOptions { MaxDegreeOfParallelism = 8, BatchOwnership = BatchOwnership.Writer, LeaveOpen = true, InFlightBytes = 1 };
        byte[] expected = Written(Uneven(nested), nested.Schema, options with { MaxDegreeOfParallelism = 1, BatchOwnership = BatchOwnership.Caller });
        long largest = Uneven(nested).Max(b => ArrowSizes.LogicalBytes(b));
        RecordBatch[] copies = [.. Uneven(nested).Select(tracker.Copy)];
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, nested.Schema, options))
        {
            foreach (RecordBatch batch in copies) writer.Write(batch);
            writer.Complete();
            Assert.InRange(writer.PeakBacklogBytes, 1, largest);
            Assert.InRange(writer.PeakRowGroupsInFlight, 1, writer.MaxRowGroupsInFlight);
        }
        tracker.AssertEachDisposedOnce();
        Assert.True(expected.AsSpan().SequenceEqual(stream.ToArray()));
    }

    /// <summary>Row groups encode at once within their rows' bytes, two at least (the open one and one before it).</summary>
    [Fact]
    public void RowGroupsInFlight_StayWithinTheirBytes_TwoAtLeast()
    {
        var (nested, _) = ParquetNestedData.Batch(88, 12_000);
        var tracker = new Tracker();
        var options = new ParquetWriteOptions
        {
            RowGroupRows = 500, MaxDegreeOfParallelism = 8, BatchOwnership = BatchOwnership.Writer, LeaveOpen = true, InFlightBytes = 1,
        };
        byte[] expected = Written(Uneven(nested), nested.Schema, options with { MaxDegreeOfParallelism = 1, BatchOwnership = BatchOwnership.Caller });
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, nested.Schema, options))
        {
            foreach (RecordBatch batch in Uneven(nested)) writer.Write(tracker.Copy(batch));
            writer.Complete();
            Assert.Equal(2, writer.PeakRowGroupsInFlight);
        }
        tracker.AssertEachDisposedOnce();
        Assert.True(expected.AsSpan().SequenceEqual(stream.ToArray()));

        // About two and a half row groups' bytes: the one opening counts (as large as the last), so three at most.
        long group = ArrowSizes.LogicalBytes(nested) * 500 / 12_000;
        RecordBatch[] copies = [.. Uneven(nested).Select(tracker.Copy)];
        using var bounded = new MemoryStream();
        using (var writer = ParquetWriter.Create(bounded, nested.Schema, options with { InFlightBytes = group * 5 / 2 }))
        {
            foreach (RecordBatch batch in copies) writer.Write(batch);
            writer.Complete();
            Assert.InRange(writer.PeakRowGroupsInFlight, 2, 3);
        }
        tracker.AssertEachDisposedOnce();
        Assert.True(expected.AsSpan().SequenceEqual(bounded.ToArray()));
    }

    /// <summary>A row group is encoded as its rows come: their batches are let go before it closes.</summary>
    [Fact]
    public async Task BatchesAreLetGo_BeforeTheirRowGroupCloses()
    {
        RecordBatch wide = ParquetWriteData.Wide(85, 24_000);
        var tracker = new Tracker();
        var options = new ParquetWriteOptions { MaxDegreeOfParallelism = 4, BatchOwnership = BatchOwnership.Writer, LeaveOpen = true }; // one row group
        using var stream = new MemoryStream();
        using var writer = ParquetWriter.Create(stream, wide.Schema, options);
        RecordBatch[] batches = Uneven(wide);
        foreach (RecordBatch batch in batches) writer.Write(tracker.Copy(batch));
        // Still open (no row group full): the batches handed over are encoded and let go meanwhile.
        for (int wait = 0; wait < 500 && tracker.DisposedOnce < tracker.Buffers; wait++) await Task.Delay(10);
        Assert.Equal(tracker.Buffers, tracker.DisposedOnce);
        Assert.Equal(0, writer.BytesWritten);
        writer.Complete();
        tracker.AssertEachDisposedOnce();
        using var file = ParquetFile.Open(new MemoryStream(stream.ToArray()));
        Assert.Equal(24_000, Assert.Single(file.Metadata.RowGroups).RowCount);
    }

    [Fact]
    public void RowGroupsByBytes_TheSameWhateverTheThreads()
    {
        RecordBatch wide = ParquetWriteData.Wide(84, 24_000);
        var options = new ParquetWriteOptions { RowGroupBytes = 300_000, BatchOwnership = BatchOwnership.Writer };
        byte[]? first = null;
        // One thread encodes each batch at once, several side by side: row groups cut by the same logical bytes.
        foreach (int threads in (int[])[1, 2, 3, 16])
        {
            var tracker = new Tracker();
            byte[] written = Written([.. Uneven(wide).Select(tracker.Copy)], wide.Schema, options with { MaxDegreeOfParallelism = threads });
            tracker.AssertEachDisposedOnce();
            first ??= written;
            Assert.True(first.AsSpan().SequenceEqual(written), $"{threads} threads write another file");
        }
        using var file = ParquetFile.Open(new MemoryStream(first!));
        Assert.True(file.Metadata.RowGroups.Count > 3, $"{file.Metadata.RowGroups.Count} row groups");
        Assert.Equal(24_000, file.Metadata.RowGroups.Sum(g => g.RowCount));

        // Row groups of several segments each: the bytes counted start again with every row group. (Compact slices: a
        // watched copy of a slice copies every buffer it holds, the whole batch's for a slice cut from it — gigabytes for
        // these 67 slices, which pushed parallel tests out of memory.)
        RecordBatch narrow = ParquetWriteData.Wide(3, 200_000);
        var larger = options with { RowGroupBytes = 16_000_000 };
        var copies = new Tracker();
        RecordBatch[] compact = [.. Uneven(narrow).Select(Compact)];
        byte[] one = Written([.. compact.Select(copies.Copy)], narrow.Schema, larger with { MaxDegreeOfParallelism = 1 });
        Assert.True(one.AsSpan().SequenceEqual(Written([.. compact.Select(copies.Copy)], narrow.Schema, larger with { MaxDegreeOfParallelism = 8 })));
        copies.AssertEachDisposedOnce();
        using var groups = ParquetFile.Open(new MemoryStream(one));
        Assert.InRange(groups.Metadata.RowGroups.Count, 3, 200_000 / 16_384 / 2); // each of several segments
    }

    [Fact]
    public void RowGroupsByBytes_CountTheRowsOwnBytes_SlicesAsTheirCopies()
    {
        // Batches sliced out of one (each holding the whole batch's buffers) close row groups where compact copies of
        // the same rows do: by the rows' logical bytes, never by the buffers they share.
        RecordBatch wide = ParquetWriteData.Wide(85, 24_000);
        var options = new ParquetWriteOptions { RowGroupBytes = 3_000_000, BatchOwnership = BatchOwnership.Writer, MaxDegreeOfParallelism = 4 };
        RecordBatch[] slices = Uneven(wide);
        var tracker = new Tracker();
        byte[] sliced = Written([.. slices.Select(tracker.Copy)], wide.Schema, options);
        tracker.AssertEachDisposedOnce();
        byte[] copied = Written([.. slices.Select(Compact)], wide.Schema, options);
        Assert.True(copied.AsSpan().SequenceEqual(sliced), "slices and their copies write other files");
        using var file = ParquetFile.Open(new MemoryStream(sliced));
        Assert.InRange(file.Metadata.RowGroups.Count, 2, slices.Length / 2);
    }

    /// <summary>A compact copy of a slice: its rows alone (not the buffers of the batch it was cut from), through Arrow IPC.</summary>
    private static RecordBatch Compact(RecordBatch slice)
    {
        using var stream = new MemoryStream();
        using (var writer = new Apache.Arrow.Ipc.ArrowStreamWriter(stream, slice.Schema, leaveOpen: true)) writer.WriteRecordBatch(slice);
        stream.Position = 0;
        using var reader = new Apache.Arrow.Ipc.ArrowStreamReader(stream);
        return reader.ReadNextRecordBatch();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void AFailingColumn_ReportsTheFirstError_AndEveryBatchIsDisposed(int threads)
    {
        // A date64 that is no whole day in the third row group's rows, a decimal wider than its precision in the fifth's.
        RecordBatch batch = Batch(
            ("ok", Fixed(Int64Type.Default, [.. Enumerable.Range(0, 5000).Select(i => (long?)i)]), true),
            ("day", Fixed(Date64Type.Default, [.. Enumerable.Range(0, 5000).Select(i => (long?)(i == 2500 ? 1 : 0))]), true),
            ("dec", Fixed(new Decimal128Type(5, 0), [.. Enumerable.Range(0, 5000).Select(i => (Int128?)(i == 4500 ? 1_000_000 : i))]), true));
        var tracker = new Tracker();
        var options = new ParquetWriteOptions { RowGroupRows = 1000, MaxDegreeOfParallelism = threads, BatchOwnership = BatchOwnership.Writer };
        var e = Assert.Throws<NotSupportedException>(() =>
            ParquetWriter.Write(new MemoryStream(), batch.Schema, Enumerable.Range(0, 10).Select(k => tracker.Copy(batch.Slice(k * 500, 500))), options)); // made as taken
        Assert.Contains("'day'", e.Message, StringComparison.Ordinal);
        tracker.AssertEachDisposedOnce();
    }

    /// <summary>
    /// Two columns failing in one segment of a row group (its columns encoded side by side, by blocking calls column by
    /// column): the error is the first column's, whichever fails first, every time; the batch disposed once.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TwoColumnsFailingInOneSegment_ReportTheFirstColumn_WhicheverFailsFirst(bool async)
    {
        // Rows 32000 (dec) and 16400 (day) lie in the second segment (16384 rows each) of one row group; the decimals
        // encode slower and fail later in it: the later column (day) mostly fails first.
        RecordBatch batch = Batch(
            ("ok", Fixed(Int64Type.Default, [.. Enumerable.Range(0, 40_000).Select(i => (long?)i)]), true),
            ("dec", Fixed(new Decimal128Type(9, 0), [.. Enumerable.Range(0, 40_000).Select(i => (Int128?)(i == 32_000 ? 10_000_000_000 : i))]), true),
            ("day", Fixed(Date64Type.Default, [.. Enumerable.Range(0, 40_000).Select(i => (long?)(i == 16_400 ? 1 : 0))]), true));
        for (int attempt = 0; attempt < 40; attempt++)
        {
            var tracker = new Tracker();
            var options = new ParquetWriteOptions { MaxDegreeOfParallelism = attempt % 2 == 0 ? 4 : 8, BatchOwnership = BatchOwnership.Writer };
            var writer = ParquetWriter.Create(new MemoryStream(), batch.Schema, options);
            var e = await Assert.ThrowsAsync<NotSupportedException>(async () =>
            {
                // A pause before completing: helpers of the pool take the lanes side by side; else the completing
                // caller runs them, in column order.
                if (async)
                {
                    await writer.WriteAsync(tracker.Copy(batch));
                    await Task.Delay(30);
                    await writer.CompleteAsync();
                }
                else
                {
                    writer.Write(tracker.Copy(batch));
                    await Task.Delay(30);
                    writer.Complete();
                }
            });
            Assert.Contains("'dec'", e.Message, StringComparison.Ordinal);
            writer.Abort();
            writer.Dispose();
            tracker.AssertEachDisposedOnce();
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void ABatchRefused_IsDisposedToo_AndTheWriterGoesOn(int threads)
    {
        RecordBatch good = Batch(("a", Fixed(Int64Type.Default, [.. Enumerable.Range(0, 3000).Select(i => (long?)i)]), true));
        RecordBatch bad = Batch(("a", Fixed(Int32Type.Default, (int?[])[1, 2, 3]), true)); // another type
        var tracker = new Tracker();
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, good.Schema, new ParquetWriteOptions
        {
            RowGroupRows = 1000, MaxDegreeOfParallelism = threads, BatchOwnership = BatchOwnership.Writer, LeaveOpen = true,
        }))
        {
            writer.Write(tracker.Copy(good));
            Assert.Throws<ArgumentException>(() => writer.Write(tracker.Copy(bad)));
            writer.Write(tracker.Copy(good));
            writer.Complete();
        }
        tracker.AssertEachDisposedOnce();
        using var file = ParquetFile.Open(new MemoryStream(stream.ToArray()));
        Assert.Equal(6000, file.Metadata.RowGroups.Sum(g => g.RowCount));
    }

    /// <summary>A stream that fails once more than <c>limit</c> bytes were written to it.</summary>
    private sealed class FailingStream(long limit) : MemoryStream
    {
        public override void Write(byte[] buffer, int offset, int count)
        {
            if (Length + count > limit) throw new IOException("the disk is full");
            base.Write(buffer, offset, count);
        }

        public override void Write(ReadOnlySpan<byte> buffer) => Write(buffer.ToArray(), 0, buffer.Length);

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Write(buffer.Span);
            return ValueTask.CompletedTask;
        }
    }

    [Theory]
    [InlineData(8, false)]
    [InlineData(8, true)]
    public async Task AFailingStream_FaultsTheWriter_AndEveryBatchIsDisposed(int threads, bool useAsync)
    {
        RecordBatch wide = ParquetWriteData.Wide(85, 24_000);
        var tracker = new Tracker();
        var writer = ParquetWriter.Create(new FailingStream(150_000), wide.Schema, new ParquetWriteOptions
        {
            RowGroupRows = 2000, MaxDegreeOfParallelism = threads, BatchOwnership = BatchOwnership.Writer,
        });
        Exception? failure = null;
        try
        {
            foreach (RecordBatch batch in Uneven(wide))
            {
                if (useAsync) await writer.WriteAsync(tracker.Copy(batch));
                else writer.Write(tracker.Copy(batch));
            }
            writer.Complete();
        }
        catch (IOException e)
        {
            failure = e;
        }
        Assert.NotNull(failure);
        Assert.Throws<InvalidOperationException>(() => writer.Write(tracker.Copy(wide.Slice(0, 10)))); // faulted, the batch still taken
        writer.Dispose();
        tracker.AssertEachDisposedOnce();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void EndRowGroup_ReturnsOnceTheRowGroupsReachedTheStream(int threads)
    {
        RecordBatch wide = ParquetWriteData.Wide(86, 12_000);
        var tracker = new Tracker();
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, wide.Schema, new ParquetWriteOptions
        {
            RowGroupRows = 1000, MaxDegreeOfParallelism = threads, BatchOwnership = BatchOwnership.Writer, LeaveOpen = true,
        }))
        {
            for (int at = 0; at < wide.Length; at += 4000)
            {
                writer.Write(tracker.Copy(wide.Slice(at, 4000)));
                writer.EndRowGroup();
                Assert.Equal(writer.BytesWritten, stream.Length);
            }
            writer.Complete();
        }
        tracker.AssertEachDisposedOnce();
    }

    [Fact]
    public void AWriterDisposedUnfinished_LetsGoOfEveryBatch()
    {
        RecordBatch wide = ParquetWriteData.Wide(87, 12_000);
        var tracker = new Tracker();
        var writer = ParquetWriter.Create(new FailingStream(0), wide.Schema, new ParquetWriteOptions
        {
            RowGroupRows = 5000, MaxDegreeOfParallelism = 8, BatchOwnership = BatchOwnership.Writer,
        });
        // The first row group closes and fails to be written later; the second stays open.
        try
        {
            writer.Write(tracker.Copy(wide.Slice(0, 6000)));
        }
        catch (IOException)
        {
            // when the magic bytes are written at once
        }
        Assert.ThrowsAny<Exception>(() => writer.Dispose());
        tracker.AssertEachDisposedOnce();
    }

    [Fact]
    public async Task BytesWrittenAndPending_CountTheRowGroupsStillBeingEncoded()
    {
        // Ten row groups at 16 threads: eight may be encoded side by side, not in BytesWritten yet. A caller splitting
        // files by size goes by BytesWritten + PendingBytes: it must count them (exactly once encoded, else estimated
        // from the ratio of those laid out), close to what the row groups take in the file.
        using var stream = new MemoryStream();
        RecordBatch first = ParquetWriteData.Wide(95, 1000);
        var writer = ParquetWriter.Create(stream, first.Schema, new ParquetWriteOptions
        {
            LeaveOpen = true, MaxDegreeOfParallelism = 16, BatchOwnership = BatchOwnership.Writer, RowGroupRows = 1000,
        });
        await writer.WriteAsync(first);
        for (int k = 1; k < 10; k++) await writer.WriteAsync(ParquetWriteData.Wide(95 + k, 1000));
        long estimate = writer.BytesWritten + writer.PendingBytes;
        await writer.CompleteAsync();
        await writer.DisposeAsync();

        stream.Position = 0;
        using var file = ParquetFile.Open(stream);
        long rowGroups = 4 + file.Metadata.Thrift!.RowGroups.Sum(g => g.TotalCompressedSize!.Value);
        Assert.InRange(estimate, rowGroups * 7 / 10, rowGroups * 13 / 10);
    }

    [Fact]
    public async Task PendingBytes_ScaleTheOpenRowGroup_ByTheRatioOfThoseLaidOut()
    {
        // At 2 threads row groups are laid out as they go (two in flight at most): their compressed size against their
        // Arrow bytes scales the open row group's Arrow bytes, close to what it then takes in the file.
        using var stream = new MemoryStream();
        RecordBatch first = ParquetWriteData.Wide(96, 4000);
        var writer = ParquetWriter.Create(stream, first.Schema, new ParquetWriteOptions
        {
            LeaveOpen = true, MaxDegreeOfParallelism = 2, BatchOwnership = BatchOwnership.Writer, RowGroupRows = 4000,
        });
        await writer.WriteAsync(first);
        for (int k = 1; k < 6; k++) await writer.WriteAsync(ParquetWriteData.Wide(96 + k, 4000));
        await writer.EndRowGroupAsync(); // all six laid out
        await writer.WriteAsync(ParquetWriteData.Wide(110, 3999)); // open, not encoded yet
        long estimate = writer.PendingBytes;
        await writer.CompleteAsync();
        await writer.DisposeAsync();

        stream.Position = 0;
        using var file = ParquetFile.Open(stream);
        long last = file.Metadata.Thrift!.RowGroups[^1].TotalCompressedSize!.Value;
        Assert.InRange(estimate, last * 8 / 10, last * 12 / 10);
    }


    /// <summary>
    /// A batch is validated (its nested columns walked for nulls the schema refuses) while row groups of the batches
    /// before it are encoded: the validation walk shares no shredder with the encoders. Column 0 of this data has
    /// non-nullable nodes whose arrays may hold nulls (a null count not zero, or unknown), so its batches are walked;
    /// when the walk used the open set's shredders, encoders lost value positions (another file, or an
    /// ArgumentOutOfRangeException).
    /// </summary>
    [Fact]
    public void ValidatingABatch_WhileRowGroupsEncode_SharesNoShredder()
    {
        var (nested, _) = ParquetNestedData.Batch(86, 12_000);
        RecordBatch column = new(new Apache.Arrow.Schema([nested.Schema.FieldsList[0]], null), [nested.Column(0)], nested.Length);
        RecordBatch[] slices = Uneven(column);
        var options = new ParquetWriteOptions { RowGroupRows = 2500, LeaveOpen = true };
        byte[] expected = Written(slices, column.Schema, options with { MaxDegreeOfParallelism = 1 });
        for (int round = 0; round < 30; round++)
        {
            var tracker = new Tracker();
            byte[] written = Written([.. slices.Select(tracker.Copy)], column.Schema, options with { MaxDegreeOfParallelism = 8, BatchOwnership = BatchOwnership.Writer });
            Assert.True(expected.AsSpan().SequenceEqual(written), $"round {round}: another file ({written.Length} bytes against {expected.Length})");
            tracker.AssertEachDisposedOnce();
        }
    }
}
