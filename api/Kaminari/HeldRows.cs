using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Kaminari;

/// <summary>
/// The rows a frame holds: batches that several frames may share, freed when the last of them is disposed and no query reads them any more. Each frame has one of these of its own
/// (<see cref="Share"/>); it is of no use once disposed, whoever else holds the rows. Of rows nobody disposes each buffer is freed by its own finalizer.
/// </summary>
internal sealed class HeldRows : IDisposable
{
    private readonly SharedBatches _batches;
    private bool _disposed;

    /// <param name="schema">The columns. One said to have no null that has one is one that may (a frame of objects some of which are missing): queries over the rows lean on it.</param>
    /// <param name="batches">The rows, taken over; none of the batches is empty.</param>
    public HeldRows(Schema schema, RecordBatch[] batches) : this(Checked(schema, batches), new SharedBatches(batches))
    {
    }

    private HeldRows(Schema schema, SharedBatches batches)
    {
        (Schema, _batches) = (schema, batches);
        Table = new("frame", schema, batches.All, hold: Hold);
    }

    private static Schema Checked(Schema schema, RecordBatch[] batches) =>
        new([.. schema.FieldsList.Select((f, c) => f.IsNullable || System.Array.TrueForAll(batches, b => ArrowNulls.Count(b.Column(c)) == 0) ? f : new Field(f.Name, f.DataType, true, f.Metadata))], schema.Metadata);

    public Schema Schema { get; }

    /// <summary>Whose disposal ends the rows, for the message of a query that comes later; null: a frame's.</summary>
    public string? Owner { get; init; }

    /// <summary>How many rows there are; known after the disposal too.</summary>
    public long Count => _batches.Starts[^1];

    /// <summary>The rows as a table of the engine's: a run holds them until it ends.</summary>
    public MemoryBatchSource Table { get; }

    /// <summary>The same of rows that are one value each, for LINQ, which knows them by no name of theirs (<see cref="ValueNames"/>).</summary>
    public MemoryBatchSource ValueTable() =>
        new("frame", new Schema([ArrowFields.Renamed(Schema.FieldsList[0], ValueNames.None)], null), _batches.All, hold: Hold) { ValueName = Schema.FieldsList[0].Name };

    /// <summary>What a stream of batches gives, gathered (<see cref="BatchCollector"/>); without <paramref name="async"/> the task is done when it returns.</summary>
    /// <param name="stream">The rows, disposed here.</param>
    /// <param name="shaped">The columns the frame is to have of each batch, which it takes over; null: as they are.</param>
    /// <param name="async">Whether to await the sources.</param>
    /// <param name="cancellationToken">Gives up.</param>
    public static async ValueTask<RecordBatch[]> GatherAsync(IBatchStream stream, Func<RecordBatch, RecordBatch>? shaped, bool async, CancellationToken cancellationToken)
    {
        using BatchCollector rows = new();
        using (stream)
        {
            while (await stream.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch) rows.Add(shaped is null ? batch : shaped(batch));
        }
        return rows.Take();
    }

    /// <summary>The same rows for another frame.</summary>
    /// <exception cref="ObjectDisposedException">This one was disposed.</exception>
    public HeldRows Share()
    {
        Hold(); // the other's to let go
        return new(Schema, _batches);
    }

    /// <summary>
    /// These rows and behind them others, which it takes over. The memory of these is shared; of batches few rows long at the end one is made, each row copied as often as
    /// the rows before it double: rows added one at a time are neither copied each time nor as many batches.
    /// </summary>
    /// <param name="batches">The rows to add, of the same columns; none of the batches is empty.</param>
    public HeldRows Append(RecordBatch[] batches)
    {
        List<RecordBatch> all = [.. _batches.All.Select(static b => ArrowBatches.SliceShared(b.Schema, [.. b.Arrays], 0, b.Length)), .. batches];
        int first = all.Count - 1;
        long rows = first < 0 ? 0 : all[first].Length;
        while (first > 0 && all[first - 1].Length < 2 * rows && all[first - 1].Length + rows <= MostJoined && IsAlike(all[first - 1], all[^1])) rows += all[--first].Length;
        if (first < all.Count - 1)
        {
            RecordBatch[] last = [.. all[first..]];
            all.RemoveRange(first, last.Length);
            all.Add(ArrowConcat.Concatenate(last, 1, ownText: true));
            foreach (RecordBatch batch in last) batch.Dispose();
        }
        return new(Schema, [.. all]) { Owner = Owner };

        // (Texts lie as views, with offsets or as a dictionary, as what gave them had them.)
        static bool IsAlike(RecordBatch a, RecordBatch b) =>
            a.Arrays.Zip(b.Arrays).All(static pair => pair.First.Data.DataType is not DictionaryType && ArrowTypes.SameType(pair.First.Data.DataType, pair.Second.Data.DataType));
    }

    private const int MostJoined = 65_536;

    /// <summary>These rows, those of some batches replaced by as many others; the memory of the rest is shared.</summary>
    /// <param name="replaced">The batches replaced, in their order.</param>
    /// <param name="batches">The rows in their place, in the order of those, which it takes over: cut into batches in any way, none of which is empty.</param>
    public HeldRows Replace(int[] replaced, RecordBatch[] batches)
    {
        List<RecordBatch> all = [];
        int next = 0, at = 0;
        long old = 0, given = 0; // the rows of those replaced so far, and of those in their place
        for (int b = 0; b < Batches; b++)
        {
            RecordBatch batch = _batches.All[b];
            if (at == replaced.Length || replaced[at] != b)
            {
                all.Add(ArrowBatches.SliceShared(batch.Schema, [.. batch.Arrays], 0, batch.Length));
                continue;
            }
            at++;
            old += batch.Length;
            // (One that goes on into the rows of the next replaced stands at the first of them.)
            for (; given < old; next++)
            {
                all.Add(batches[next]);
                given += batches[next].Length;
            }
        }
        return new(Schema, [.. all]) { Owner = Owner };
    }

    /// <summary>The first row of each batch, and at last how many rows there are.</summary>
    public long[] Starts => _batches.Starts;

    /// <summary>Keeps the rows until what it gives is disposed.</summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public IDisposable Hold() => !Volatile.Read(ref _disposed) && _batches.TryHold() ? new Held(_batches) : throw new ObjectDisposedException(Owner ?? nameof(DataFrame), $"The {(Owner is null ? "frame" : "catalog that made the table")} was disposed, and its rows with it.");

    /// <summary>The batch a row is in, and its place there.</summary>
    /// <exception cref="ArgumentOutOfRangeException">There is no such row.</exception>
    public (int Batch, int Row) Find(long row)
    {
        if ((ulong)row >= (ulong)Count) throw new ArgumentOutOfRangeException(nameof(row), row, $"The frame has {Count} rows, counted from 0.");
        int at = System.Array.BinarySearch(_batches.Starts, row);
        if (at < 0) at = ~at - 1;
        return (at, (int)(row - _batches.Starts[at]));
    }

    /// <summary>How many batches there are.</summary>
    public int Batches => _batches.All.Length;

    /// <summary>The rows before a batch.</summary>
    public long Before(int batch) => _batches.Starts[batch];

    /// <summary>A batch, the frame's own: to be read while the rows are held.</summary>
    public RecordBatch this[int batch] => _batches.All[batch];

    /// <summary>How many rows have a null in the column at a place.</summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public long NullCount(int column)
    {
        using IDisposable held = Hold();
        return _batches.All.Sum(batch => ArrowNulls.Count(batch.Column(column)));
    }

    /// <summary>The batches one after another, each a reference more to its memory, for the caller to dispose; the rows are held until the stream is disposed.</summary>
    /// <exception cref="ObjectDisposedException">The frame was disposed.</exception>
    public IBatchStream Read() => new Reader(this, Hold());

    public void Dispose()
    {
        if (!Interlocked.Exchange(ref _disposed, true)) _batches.Release();
    }

    private sealed class SharedBatches
    {
        private int _holders = 1;

        public SharedBatches(RecordBatch[] batches)
        {
            All = batches;
            Starts = new long[batches.Length + 1];
            for (int b = 0; b < batches.Length; b++) Starts[b + 1] = Starts[b] + batches[b].Length;
        }

        public RecordBatch[] All { get; }

        /// <summary>The first row of each batch, and at last how many rows there are.</summary>
        public long[] Starts { get; }

        /// <summary>One holder more; false where the last one has let go.</summary>
        public bool TryHold()
        {
            for (int holders = Volatile.Read(ref _holders); holders > 0;)
            {
                int now = Interlocked.CompareExchange(ref _holders, holders + 1, holders);
                if (now == holders) return true;
                holders = now;
            }
            return false;
        }

        public void Release()
        {
            if (Interlocked.Decrement(ref _holders) > 0) return;
            foreach (RecordBatch batch in All) batch.Dispose();
        }
    }

    private sealed class Held(SharedBatches batches) : IDisposable
    {
        private bool _released;

        public void Dispose()
        {
            if (!Interlocked.Exchange(ref _released, true)) batches.Release();
        }
    }

    private sealed class Reader(HeldRows rows, IDisposable held) : IBatchStream
    {
        private int _next;

        public Schema Schema => rows.Schema;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_next == rows._batches.All.Length) return null;
            RecordBatch batch = rows._batches.All[_next++];
            return ArrowBatches.SliceShared(batch.Schema, [.. batch.Arrays], 0, batch.Length);
        }

        public void Dispose()
        {
            _next = rows._batches.All.Length;
            held.Dispose();
        }
    }
}
