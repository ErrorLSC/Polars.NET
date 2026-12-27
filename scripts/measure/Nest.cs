using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Grouping;
using Kaminari.Seseragi.Files.Parquet;

// run.sh time nest <carry|map|sum|key|look>: the falsifier of the nested types' design, on lists and maps as DuckDB writes them
// (nest_gen.py) or made here (ITEMS=<items a list>, carry and sum). Kernels alone, written here, block by block (B rows) as a
// worker would call them, T threads over the batches; each arm in turn in one process, the median of five after one that is
// dropped (and checked: the arms must make the same rows).
//   carry   a list column through a filter that keeps KEEP percent and a step that reads values, then into batches (the sink);
//           and the rows of one big batch in a random order into batches (a sort read out). A: Arrow's running offsets, the
//           items moved by Compact / Take, then by the appender; B: a start and an end a row, the items copied by the appender
//           alone; kept: the rows kept appended straight from the source (no step between); ArrowTake: the kernel there is.
//   map     sum(m['k3']) behind a filter of KEEP percent (ENTRIES=64: the maps of 64 entries)
//   sum     sum(list_sum(l)): a vector call a list, a scalar loop a list, an owner an item and a grouped add
//   key     GROUP BY m, count(*): the map encoded as bytes that keep its order (and with lengths, which keep none), grouped by
//           KeyGroups, beside a column that holds those bytes already
static unsafe class Nest
{
    private static readonly List<MemoryHandle> s_pins = [];
    private static int s_blockRows, s_threads;

    private static T* Pin<T>(ArrowBuffer buffer) where T : unmanaged
    {
        MemoryHandle handle = buffer.Memory.Pin();
        s_pins.Add(handle);
        return (T*)handle.Pointer;
    }

    private static int Env(string name, int otherwise) => int.TryParse(Environment.GetEnvironmentVariable(name), out int v) ? v : otherwise;

    private static List<RecordBatch> Read(string data, string name)
    {
        using ParquetFile file = ParquetFile.Open(Path.Combine(data, name + ".parquet"));
        using ParquetReader reader = file.OpenReader();
        return [.. reader.ReadBatches()];
    }

    public static void Run(string data, string[] args)
    {
        s_blockRows = Env("B", 2048);
        string what = args.Length > 2 ? args[2] : "look";
        Console.WriteLine($"nest {what}: sizeof(ColumnBlock) = {sizeof(ColumnBlock)}, blocks of {s_blockRows} rows, Vector256 {Vector256.IsHardwareAccelerated}");
        switch (what)
        {
            case "look": Look(data); break;
            case "carry": Carry(data); break;
            case "map": Map(data); break;
            case "mapq": MapQuery(data); break;
            case "items": Items(data); break;
            case "sum": Sum(data); break;
            case "key": Key(data); break;
            case "vectors": Vectors(); break;
            default: throw new ArgumentException($"no '{what}': carry, map, mapq, items, sum, key, vectors, look");
        }
    }

    private static void Look(string data)
    {
        foreach (string name in (string[])["nest", "nest64"])
        {
            List<RecordBatch> batches = Read(data, name);
            Console.WriteLine($"{name}: {batches.Count} batches, rows {string.Join(",", batches.Select(static b => b.Length).Distinct().Take(6))}; ledger {NativeMemoryLedger.Bytes >> 20} MB");
            foreach (Field f in batches[0].Schema.FieldsList) Console.WriteLine($"  {f.Name}: {Show(batches[0].Column(batches[0].Schema.GetFieldIndex(f.Name)).Data)}");
            foreach (RecordBatch b in batches) b.Dispose();
        }
        static string Show(ArrayData d) => $"{d.DataType.Name}[{d.Length} at {d.Offset}, nulls {d.NullCount}, buffers {string.Join("/", d.Buffers.Select(static b => b.Length))}]" + (d.Children is { Length: > 0 } c ? " <" + string.Join(", ", c.Select(Show)) + ">" : "");
    }

    // ---- the threads -------------------------------------------------------------------------------------------------------

    private sealed class Crew : IDisposable
    {
        private readonly Thread[] _threads;
        private readonly SemaphoreSlim[] _go;
        private readonly CountdownEvent _done;
        private Action<int> _body;
        private volatile bool _stop;

        public Crew(int count)
        {
            _go = [.. Enumerable.Range(0, count).Select(static _ => new SemaphoreSlim(0))];
            _done = new(count);
            _threads = [.. Enumerable.Range(0, count).Select(i => new Thread(() => { while (true) { _go[i].Wait(); if (_stop) return; _body(i); _done.Signal(); } }) { IsBackground = true })];
            foreach (Thread t in _threads) t.Start();
        }

        public int Count => _threads.Length;

        /// <summary>Every thread takes units until none is left.</summary>
        public void Run(int units, Action<int, int> unit)
        {
            int next = 0;
            _body = thread => { for (int u; (u = Interlocked.Increment(ref next) - 1) < units;) unit(thread, u); };
            _done.Reset();
            foreach (SemaphoreSlim go in _go) go.Release();
            _done.Wait();
        }

        public void Dispose()
        {
            _stop = true;
            foreach (SemaphoreSlim go in _go) go.Release();
        }
    }

    /// <summary>What a thread keeps: a scratch, the batches it makes (a list of Int64), what it adds up.</summary>
    private sealed class State : IDisposable
    {
        private static readonly Schema s_schema = new([new Field("l", new ListType(Int64Type.Default), true)], null);
        public readonly BlockScratch Scratch = new();
        private readonly NativeStructBuilder _rows = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(s_schema.FieldsList));
        public readonly NativeListBuilder List;
        public readonly NativeFixedWidthBuilder<long> Items;
        private int _pending;
        public bool Verify;
        public long Sum, Check, Rows, ItemCount;
        public KeyGroups Groups;
        public int[] Counts = [];

        public State()
        {
            List = (NativeListBuilder)_rows.Children[0];
            Items = (NativeFixedWidthBuilder<long>)List.Values;
        }

        /// <summary>Rows were appended to the list: a batch goes once it has enough.</summary>
        public void Appended(int rows, int batchRows = 65536)
        {
            _rows.EndStructs(rows);
            _pending += rows;
            if (_pending >= batchRows) Cut();
        }

        public void Cut()
        {
            if (_pending == 0) return;
            using RecordBatch batch = _rows.ExportBatch(s_schema);
            _pending = 0;
            if (Verify) Add((ListArray)batch.Column(0));
        }

        public void Add(ListArray lists)
        {
            ReadOnlySpan<int> offsets = lists.ValueOffsets;
            ReadOnlySpan<long> items = ((Int64Array)lists.Values).Values;
            if (lists.NullCount != 0 || lists.Offset != 0) throw new InvalidOperationException("a result with nulls or an offset");
            for (int r = 0; r < lists.Length; r++)
            {
                long h = 0;
                for (int i = offsets[r], j = 1; i < offsets[r + 1]; i++, j++) h += items[i] * j;
                Check += h * h + h;
            }
            Rows += lists.Length;
            ItemCount += offsets[lists.Length] - offsets[0];
        }

        public void Clear() => (Sum, Check, Rows, ItemCount) = (0, 0, 0, 0);

        public void Dispose()
        {
            Scratch.Dispose();
            _rows.Dispose();
            Groups?.Dispose();
        }
    }

    private sealed record Arm(string Name, Action<State, int> Unit, Action<State> End = null, Action<State> Begin = null);

    private static void Time(string title, long rows, int units, params Arm[] arms)
    {
        if (Environment.GetEnvironmentVariable("ARM") is { } only) arms = [.. arms.Where(arm => arm.Name.Contains(only))]; // ARM: the arms named so alone (prof)
        if (arms.Length == 0) return;
        foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(','))
        {
            using Crew crew = new(s_threads = int.Parse(o));
            State[] states = [.. Enumerable.Range(0, crew.Count).Select(static _ => new State())];
            string[] said = new string[arms.Length];
            double Once(int a, bool verify)
            {
                foreach (State s in states) { s.Clear(); s.Verify = verify; arms[a].Begin?.Invoke(s); }
                long t = Stopwatch.GetTimestamp();
                crew.Run(units, (thread, u) => { arms[a].Unit(states[thread], u); states[thread].Scratch.Reset(); });
                crew.Run(crew.Count, (thread, _) => { State s = states[thread]; s.Cut(); arms[a].End?.Invoke(s); }); // (a unit a thread, about: what is left is little)
                foreach (State s in states) { s.Cut(); arms[a].End?.Invoke(s); }
                double ms = Stopwatch.GetElapsedTime(t).TotalMilliseconds;
                if (verify) said[a] = $"sum {states.Sum(static s => s.Sum)} rows {states.Sum(static s => s.Rows)} items {states.Sum(static s => s.ItemCount)} check {states.Aggregate(0L, static (sum, s) => unchecked(sum + s.Check))}";
                return ms;
            }
            for (int a = 0; a < arms.Length; a++) Once(a, verify: true);
            // (An arm named in brackets does other work: beside the others, not compared with them.)
            if (said.Where((_, a) => !arms[a].Name.StartsWith('(')).Distinct().Count() != 1) throw new InvalidOperationException($"{title}, T{o}: the arms differ: {string.Join(" | ", arms.Select((arm, a) => $"{arm.Name}: {said[a]}"))}");
            List<double>[] times = [.. arms.Select(static _ => new List<double>())];
            for (int round = 0; round < Env("ROUNDS", 5); round++)
                for (int a = 0; a < arms.Length; a++) times[a].Add(Once(a, verify: false));
            double first = 0;
            for (int a = 0; a < arms.Length; a++)
            {
                times[a].Sort();
                double m = times[a][times[a].Count / 2];
                if (a == 0) first = m;
                NativeMemoryLedger.ResetPeak(); long before = NativeMemoryLedger.Bytes; Once(a, verify: false); long peak = NativeMemoryLedger.Peak - before;
                Console.WriteLine($"{title,-26} {arms[a].Name,-22} T{o,-3} {m,8:F2} ms {m * 1e6 / rows,7:F2} ns/row  x{m / first,5:F2}  peak {peak / 1048576.0,7:F1} MB");
            }
            Console.WriteLine($"  {said[0]}");
            foreach (State s in states) s.Dispose();
        }
    }

    // ---- kernels -----------------------------------------------------------------------------------------------------------

    /// <summary>The rows whose <paramref name="sel"/> is below <paramref name="below"/> as bits; how many.</summary>
    private static int Mask(int* sel, int n, int below, ulong* mask)
    {
        int kept = 0;
        for (int w = 0; w * 64 < n; w++)
        {
            ulong bits = 0;
            int end = Math.Min(64, n - w * 64);
            for (int i = 0; i < end; i++) bits |= (sel[w * 64 + i] < below ? 1UL : 0UL) << i;
            mask[w] = bits;
            kept += BitOperations.PopCount(bits);
        }
        return kept;
    }

    /// <summary>A: the items of the rows kept, next to each other (rows kept that follow each other in one copy).</summary>
    private static void CopyKept<T>(ulong* mask, int n, int* offsets, T* from, T* to) where T : unmanaged
    {
        for (int w = 0; w * 64 < n; w++)
        {
            ulong bits = mask[w];
            while (bits != 0)
            {
                int start = BitOperations.TrailingZeroCount(bits), run = BitOperations.TrailingZeroCount(~(bits >> start));
                int first = offsets[w * 64 + start], count = offsets[w * 64 + start + run] - first;
                new ReadOnlySpan<T>(from + first, count).CopyTo(new Span<T>(to, count));
                to += count;
                bits = run == 64 ? 0 : bits & ~(((1UL << run) - 1) << start);
            }
        }
    }

    /// <summary>A: the running offsets of the rows kept (one more than them); the items they span.</summary>
    private static int KeptOffsets(ulong* mask, int n, int* offsets, int* to)
    {
        int at = 0, k = 0;
        to[0] = 0;
        for (int w = 0; w * 64 < n; w++)
        {
            for (ulong bits = mask[w]; bits != 0; bits &= bits - 1)
            {
                int r = w * 64 + BitOperations.TrailingZeroCount(bits);
                at += offsets[r + 1] - offsets[r];
                to[++k] = at;
            }
        }
        return at;
    }

    /// <summary>B: the start and the end of each row kept (8 bytes a row).</summary>
    private static void KeptPairs(ulong* mask, int n, int* offsets, int* starts, int* ends)
    {
        int k = 0;
        for (int w = 0; w * 64 < n; w++)
        {
            for (ulong bits = mask[w]; bits != 0; bits &= bits - 1)
            {
                int r = w * 64 + BitOperations.TrailingZeroCount(bits);
                starts[k] = offsets[r];
                ends[k++] = offsets[r + 1];
            }
        }
    }

    /// <summary>The items of rows given by their starts and ends, next to each other (ranges that follow each other in one copy).</summary>
    private static void CopyRanges<T>(int* starts, int* ends, int n, T* from, T* to) where T : unmanaged
    {
        for (int i = 0; i < n;)
        {
            int first = starts[i], last = ends[i];
            for (i++; i < n && starts[i] == last; i++) last = ends[i];
            new ReadOnlySpan<T>(from + first, last - first).CopyTo(new Span<T>(to, last - first));
            to += last - first;
        }
    }

    /// <summary>The sink, A: lists with running offsets (from 0) and their items in one run.</summary>
    private static void AppendRunning(State s, int* offsets, long* items, int n)
    {
        Span<int> lengths = s.Scratch.Rent<int>(n);
        for (int i = 0; i < n; i++) lengths[i] = offsets[i + 1] - offsets[i];
        new ReadOnlySpan<long>(items + offsets[0], offsets[n] - offsets[0]).CopyTo(s.Items.AppendSlots(offsets[n] - offsets[0]));
        s.List.AppendLists(lengths);
        s.Appended(n);
    }

    /// <summary>The sink, B: lists given by their starts and ends over items that lie anywhere.</summary>
    private static void AppendPairs(State s, int* starts, int* ends, long* items, int n)
    {
        Span<int> lengths = s.Scratch.Rent<int>(n);
        int total = 0;
        for (int i = 0; i < n; i++) total += lengths[i] = ends[i] - starts[i];
        fixed (long* to = s.Items.AppendSlots(total)) CopyRanges(starts, ends, n, items, to);
        s.List.AppendLists(lengths);
        s.Appended(n);
    }

    // ---- carry -------------------------------------------------------------------------------------------------------------

    private readonly struct Lists(int* offsets, long* items, int* sel, int rows)
    {
        public readonly int* Offsets = offsets;
        public readonly long* Items = items;
        public readonly int* Sel = sel;
        public readonly int Rows = rows;
    }

    private static List<RecordBatch> ListBatches(string data, out string from)
    {
        int items = Env("ITEMS", 0);
        from = items == 0 ? "nest.parquet (20 items)" : $"made here ({items} items)";
        if (items == 0) return Read(data, "nest");
        // Lists of `items` items each, 80M items in all (4M rows at most), in batches of 65536 rows.
        long rows = Math.Min(4_000_000, 80_000_000 / items);
        Schema schema = new([new Field("sel", Int32Type.Default, true), new Field("l", new ListType(Int64Type.Default), true)], null);
        List<RecordBatch> batches = [];
        var pool = PooledArrowAllocator.Instance;
        for (long first = 0; first < rows; first += 65536)
        {
            int n = (int)Math.Min(65536, rows - first);
            ArrowBuffer.Builder<int> sel = new(n), offsets = new(n + 1);
            ArrowBuffer.Builder<long> values = new(n * items);
            offsets.Append(0);
            for (long r = first; r < first + n; r++)
            {
                sel.Append((int)(((ulong)r * 0x9E3779B97F4A7C15UL) >> 33) % 100);
                for (int j = 0; j < items; j++) values.Append((r * items + j) * 2654435761L % 1000003);
                offsets.Append((int)((r - first + 1) * items));
            }
            ArrayData child = new(Int64Type.Default, n * items, 0, 0, [ArrowBuffer.Empty, values.Build(pool)]);
            batches.Add(new(schema, [new Int32Array(sel.Build(pool), ArrowBuffer.Empty, n, 0, 0), new ListArray(new ArrayData(schema.GetFieldByName("l").DataType, n, 0, 0, [ArrowBuffer.Empty, offsets.Build(pool)], [child]))], n));
        }
        return batches;
    }

    private static Lists Open(RecordBatch batch)
    {
        ListArray l = (ListArray)batch.Column(batch.Schema.GetFieldIndex("l"));
        Int32Array sel = (Int32Array)batch.Column(batch.Schema.GetFieldIndex("sel"));
        if (l.NullCount != 0 || l.Offset != 0 || l.Values.NullCount != 0) throw new InvalidOperationException("lists with nulls or an offset");
        return new(Pin<int>(l.ValueOffsetsBuffer), Pin<long>(((Int64Array)l.Values).ValueBuffer), Pin<int>(sel.ValueBuffer), batch.Length);
    }

    private static void Carry(string data)
    {
        List<RecordBatch> batches = ListBatches(data, out string from);
        Lists[] lists = [.. batches.Select(Open)];
        long rows = batches.Sum(static b => (long)b.Length);
        int keep = Env("KEEP", 50), block = s_blockRows;
        Console.WriteLine($"carry: {rows} rows of {from}, {keep} % kept");

        void Blocks(State s, int unit, Action<State, Lists, int, int, int, IntPtr> kept)
        {
            Lists l = lists[unit];
            for (int start = 0; start < l.Rows; start += block)
            {
                int n = Math.Min(block, l.Rows - start);
                ulong* mask = s.Scratch.RentPointer<ulong>((n + 63) / 64);
                kept(s, l, start, n, Mask(l.Sel + start, n, keep, mask), (IntPtr)mask);
                s.Scratch.Reset();
            }
        }
        Time("filter, a step, the sink", rows, lists.Length,
            new Arm("A offsets", (s, u) => Blocks(s, u, static (s, l, start, n, kept, at) =>
            {
                ulong* mask = (ulong*)at;
                int* offsets = s.Scratch.RentPointer<int>(kept + 1);
                int total = KeptOffsets(mask, n, l.Offsets + start, offsets);
                long* items = s.Scratch.RentPointer<long>(total);
                CopyKept(mask, n, l.Offsets + start, l.Items, items);
                AppendRunning(s, offsets, items, kept);
            })),
            new Arm("B start and end", (s, u) => Blocks(s, u, static (s, l, start, n, kept, at) =>
            {
                ulong* mask = (ulong*)at;
                int* starts = s.Scratch.RentPointer<int>(kept), ends = s.Scratch.RentPointer<int>(kept);
                KeptPairs(mask, n, l.Offsets + start, starts, ends);
                AppendPairs(s, starts, ends, l.Items, kept);
            })),
            new Arm("kept (no step)", (s, u) => Blocks(s, u, static (s, l, start, n, kept, at) =>
            {
                ulong* mask = (ulong*)at;
                Span<int> lengths = s.Scratch.Rent<int>(kept);
                int k = 0, total = 0;
                for (int w = 0; w * 64 < n; w++)
                    for (ulong bits = mask[w]; bits != 0; bits &= bits - 1)
                    {
                        int r = start + w * 64 + BitOperations.TrailingZeroCount(bits);
                        total += lengths[k++] = l.Offsets[r + 1] - l.Offsets[r];
                    }
                fixed (long* to = s.Items.AppendSlots(total)) CopyKept(mask, n, l.Offsets + start, l.Items, to);
                s.List.AppendLists(lengths);
                s.Appended(kept);
            })));

        // A sort read out: the rows of one batch in an order that is no order, a morsel of 65536 a unit.
        using RecordBatch whole = ArrowConcat.Concatenate(batches, Environment.ProcessorCount);
        foreach (RecordBatch b in batches) b.Dispose();
        Lists all = Open(whole);
        ListArray wholeList = (ListArray)whole.Column(whole.Schema.GetFieldIndex("l"));
        int* order = (int*)NativeMemory.Alloc((nuint)rows, sizeof(int));
        for (int i = 0; i < rows; i++) order[i] = i;
        Random random = new(7);
        for (int i = (int)rows - 1; i > 0; i--) { int j = random.Next(i + 1); (order[i], order[j]) = (order[j], order[i]); }
        if (Env("ORDERED", 0) == 1) for (int i = 0; i < rows; i++) order[i] = i;
        const int Morsel = 65536;
        void Taken(State s, int unit, Action<State, IntPtr, int> rowsOf)
        {
            int from = unit * Morsel, to = (int)Math.Min(rows, from + Morsel);
            for (int start = from; start < to; start += block)
            {
                rowsOf(s, (IntPtr)(order + start), Math.Min(block, to - start));
                s.Scratch.Reset();
            }
        }
        Time("a sort read out", rows, (int)((rows + Morsel - 1) / Morsel),
            new Arm("A offsets", (s, u) => Taken(s, u, (s, at, n) =>
            {
                int* r = (int*)at, offsets = s.Scratch.RentPointer<int>(n + 1);
                int total = 0;
                offsets[0] = 0;
                for (int i = 0; i < n; i++) offsets[i + 1] = total += all.Offsets[r[i] + 1] - all.Offsets[r[i]];
                long* items = s.Scratch.RentPointer<long>(total);
                for (int i = 0; i < n; i++) new ReadOnlySpan<long>(all.Items + all.Offsets[r[i]], offsets[i + 1] - offsets[i]).CopyTo(new Span<long>(items + offsets[i], offsets[i + 1] - offsets[i]));
                AppendRunning(s, offsets, items, n);
            })),
            new Arm("B start and end", (s, u) => Taken(s, u, (s, at, n) =>
            {
                int* r = (int*)at, starts = s.Scratch.RentPointer<int>(n), ends = s.Scratch.RentPointer<int>(n);
                for (int i = 0; i < n; i++) { starts[i] = all.Offsets[r[i]]; ends[i] = all.Offsets[r[i] + 1]; }
                AppendPairs(s, starts, ends, all.Items, n);
            })),
            new Arm("ArrowTake (no sink)", (s, u) => Taken(s, u, (s, at, n) =>
            {
                using ListArray taken = (ListArray)ArrowTake.Take(wholeList, new ReadOnlySpan<int>((int*)at, n));
                if (s.Verify) s.Add(taken);
            })));
        NativeMemory.Free(order);
    }

    // ---- map ---------------------------------------------------------------------------------------------------------------

    private readonly struct Maps(int* offsets, Int128* keys, int* values, int* sel, int rows)
    {
        public readonly int* Offsets = offsets;
        public readonly Int128* Keys = keys;
        public readonly int* Values = values;
        public readonly int* Sel = sel;
        public readonly int Rows = rows;
    }

    private static Maps OpenMap(RecordBatch batch)
    {
        IArrowArray m = batch.Column(batch.Schema.GetFieldIndex("m"));
        ArrayData entries = m.Data.Children[0], keys = entries.Children[0], values = entries.Children[1];
        if (m.Data.NullCount != 0 || m.Data.Offset != 0 || keys.Buffers.Length != 2 || keys.DataType is not StringViewType || values.NullCount != 0) throw new InvalidOperationException($"maps with nulls, an offset or long keys: {keys.DataType.Name}, {keys.Buffers.Length} buffers");
        return new(Pin<int>(m.Data.Buffers[1]), Pin<Int128>(keys.Buffers[1]), Pin<int>(values.Buffers[1]), Pin<int>(((Int32Array)batch.Column(batch.Schema.GetFieldIndex("sel"))).ValueBuffer), batch.Length);
    }

    /// <summary>The value of the last entry with the key among those from <paramref name="start"/> to <paramref name="end"/>; 0 without one.</summary>
    private static int Lookup(Int128* keys, int* values, int start, int end, Int128 key)
    {
        int found = 0;
        for (int i = start; i < end; i++) found = keys[i] == key ? values[i] : found;
        return found;
    }

    private static void Map(string data)
    {
        List<RecordBatch> batches = Read(data, Env("ENTRIES", 8) == 64 ? "nest64" : "nest");
        Maps[] maps = [.. batches.Select(OpenMap)];
        long rows = batches.Sum(static b => (long)b.Length);
        int block = s_blockRows;
        Int128 key = 2 | (Int128)'k' << 32 | (Int128)'3' << 40; // the view of "k3"
        // The engine's own kernels over the same batches (NestedBlocks, BlockKernels), as a worker runs them after a filter.
        ArrowBlocks[] opened = [.. batches.Select(static b => { var blocks = new ArrowBlocks(); blocks.Open([b.Column(b.Schema.GetFieldIndex("m"))], views: true); return blocks; })];
        var looked = new ArrowBlocks();
        looked.Open([new StringViewArray.Builder().Append("k3").Build()], views: true);
        static long Valid(in ColumnBlock found, ulong* mask)
        {
            long sum = 0;
            int* values = (int*)found.Values;
            if (found.Storage == StorageType.Null) return 0;
            for (int w = 0; w * 64 < found.Length; w++)
            {
                ulong bits = (found.Valid == null ? ulong.MaxValue : found.Valid[w]) & (mask == null ? ulong.MaxValue : mask[w]);
                if (w == (found.Length - 1) / 64 && (found.Length & 63) != 0) bits &= (1UL << (found.Length & 63)) - 1;
                for (; bits != 0; bits &= bits - 1) sum += values[w * 64 + BitOperations.TrailingZeroCount(bits)];
            }
            return sum;
        }
        ColumnBlock Key(State s, int n)
        {
            ColumnBlock k = looked.Block(0, 0, 1, s.Scratch);
            (k.Encoding, k.Length) = (BlockEncoding.Constant, n);
            return k;
        }
        foreach (int keep in (Environment.GetEnvironmentVariable("KEEP") ?? "10,50,90").Split(',').Select(int.Parse))
        {
            void Blocks(State s, int unit, Action<State, Maps, int, int, int, IntPtr> kept)
            {
                Maps m = maps[unit];
                for (int start = 0; start < m.Rows; start += block)
                {
                    int n = Math.Min(block, m.Rows - start);
                    ulong* mask = s.Scratch.RentPointer<ulong>((n + 63) / 64);
                    kept(s, m, start, n, Mask(m.Sel + start, n, keep, mask), (IntPtr)mask);
                    s.Scratch.Reset();
                }
            }
            Time($"sum(m['k3']) {keep} % kept", rows, maps.Length,
                new Arm("by the mask", (s, u) => Blocks(s, u, (s, m, start, n, kept, at) =>
                {
                    ulong* mask = (ulong*)at;
                    long sum = 0;
                    for (int w = 0; w * 64 < n; w++)
                        for (ulong bits = mask[w]; bits != 0; bits &= bits - 1)
                        {
                            int r = start + w * 64 + BitOperations.TrailingZeroCount(bits);
                            sum += Lookup(m.Keys, m.Values, m.Offsets[r], m.Offsets[r + 1], key);
                        }
                    s.Sum += sum;
                })),
                new Arm("A compact, look up", (s, u) => Blocks(s, u, (s, m, start, n, kept, at) =>
                {
                    ulong* mask = (ulong*)at;
                    int* offsets = s.Scratch.RentPointer<int>(kept + 1);
                    int total = KeptOffsets(mask, n, m.Offsets + start, offsets);
                    Int128* keys = s.Scratch.RentPointer<Int128>(total);
                    int* values = s.Scratch.RentPointer<int>(total);
                    CopyKept(mask, n, m.Offsets + start, m.Keys, keys);
                    CopyKept(mask, n, m.Offsets + start, m.Values, values);
                    int* found = s.Scratch.RentPointer<int>(kept);
                    for (int i = 0; i < kept; i++) found[i] = Lookup(keys, values, offsets[i], offsets[i + 1], key);
                    long sum = 0;
                    for (int i = 0; i < kept; i++) sum += found[i];
                    s.Sum += sum;
                })),
                new Arm("B compact, look up", (s, u) => Blocks(s, u, (s, m, start, n, kept, at) =>
                {
                    ulong* mask = (ulong*)at;
                    int* starts = s.Scratch.RentPointer<int>(kept), ends = s.Scratch.RentPointer<int>(kept);
                    KeptPairs(mask, n, m.Offsets + start, starts, ends);
                    int* found = s.Scratch.RentPointer<int>(kept);
                    for (int i = 0; i < kept; i++) found[i] = Lookup(m.Keys, m.Values, starts[i], ends[i], key);
                    long sum = 0;
                    for (int i = 0; i < kept; i++) sum += found[i];
                    s.Sum += sum;
                })),
                new Arm("engine: compact first", (s, u) => Blocks(s, u, (s, m, start, n, kept, at) =>
                {
                    if (kept == 0) return;
                    ColumnBlock all = opened[u].Block(0, start, n, s.Scratch);
                    ColumnBlock few = kept == n ? all : BlockKernels.Compact(all, new ReadOnlySpan<ulong>((ulong*)at, (n + 63) / 64), kept, s.Scratch);
                    s.Sum += Valid(NestedBlocks.MapValue(few, Key(s, kept), default, s.Scratch), null);
                })),
                new Arm("engine: by the selection", (s, u) => Blocks(s, u, (s, m, start, n, kept, at) =>
                {
                    if (kept == 0) return;
                    ColumnBlock all = opened[u].Block(0, start, n, s.Scratch);
                    s.Sum += Valid(NestedBlocks.MapValue(all, Key(s, n), new ReadOnlySpan<ulong>((ulong*)at, (n + 63) / 64), s.Scratch), (ulong*)at);
                })),
                new Arm("engine: every row", (s, u) => Blocks(s, u, (s, m, start, n, kept, at) =>
                {
                    ColumnBlock all = opened[u].Block(0, start, n, s.Scratch);
                    s.Sum += Valid(NestedBlocks.MapValue(all, Key(s, n), default, s.Scratch), (ulong*)at);
                })),
                new Arm("every row, then the mask", (s, u) => Blocks(s, u, (s, m, start, n, kept, at) =>
                {
                    ulong* mask = (ulong*)at;
                    int* found = s.Scratch.RentPointer<int>(n);
                    for (int i = 0; i < n; i++) found[i] = Lookup(m.Keys, m.Values, m.Offsets[start + i], m.Offsets[start + i + 1], key);
                    long sum = 0;
                    for (int w = 0; w * 64 < n; w++)
                        for (ulong bits = mask[w]; bits != 0; bits &= bits - 1) sum += found[w * 64 + BitOperations.TrailingZeroCount(bits)];
                    s.Sum += sum;
                })));
        }
    }

    /// <summary>
    /// The query whole on the engine, sum(m['k3']) behind a filter that keeps KEEP percent: with the rows kept compacted first as other
    /// columns are (EngineOptions.CompactNestedBelow as CompactBelow, 0.75) and as lists and maps are by default, in turn in one process (a b b a).
    /// </summary>
    private static void MapQuery(string data)
    {
        List<RecordBatch> batches = Read(data, Env("ENTRIES", 8) == 64 ? "nest64" : "nest");
        Kaminari.Samidare.Sql.SqlCatalog catalog = new();
        catalog.Register("nest", new Kaminari.Inazuma.MemoryBatchSource("nest", batches[0].Schema, batches));
        foreach (int keep in (Environment.GetEnvironmentVariable("KEEP") ?? "10,50,90").Split(',').Select(int.Parse))
        {
            var (plan, sources, inOrder) = Kaminari.Samidare.SqlFrontend.Plan(catalog, Backend.Instance, $"SELECT sum(m['k3']) AS s FROM nest WHERE sel < {keep}");
            foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(','))
            {
                Kaminari.Inazuma.CompiledQuery[] ways = [Kaminari.Inazuma.CompiledQuery.Create(plan, sources, new(Threads: int.Parse(o), CompactNestedBelow: 0.75), inOrder), Kaminari.Inazuma.CompiledQuery.Create(plan, sources, new(Threads: int.Parse(o)), inOrder)];
                static string Run(Kaminari.Inazuma.CompiledQuery query)
                {
                    using Kaminari.Inazuma.IBatchStream stream = query.Execute();
                    string said = "";
                    while (stream.ReadNextRecordBatch() is { } batch) { using (batch) said += batch.Length == 0 ? "" : batch.Column(0) switch { Int64Array x => x.GetValue(0).ToString(), Decimal128Array x => x.GetString(0), var other => other.GetType().Name }; }
                    return said;
                }
                string[] said = [.. ways.Select(Run)];
                if (said[0] != said[1]) throw new InvalidOperationException($"the two ways differ: {said[0]} and {said[1]}");
                List<double>[] of = [[], []];
                for (var w = Stopwatch.StartNew(); w.Elapsed.TotalSeconds < 2 || of[0].Count < 6;)
                {
                    foreach (int which in (int[])[0, 1, 1, 0]) { long t = Stopwatch.GetTimestamp(); Run(ways[which]); of[which].Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds); }
                }
                double a = of[0].Order().ElementAt(of[0].Count / 2), b = of[1].Order().ElementAt(of[1].Count / 2);
                Console.WriteLine($"query sum(m['k3']) {keep} % kept  T{o,-3} compacted first {a,8:F2} ms -> by the selection from an eighth on {b,8:F2} ms  x{b / a:F3}  (sum {said[0]})");
            }
        }
    }

    /// <summary>
    /// A program over the items of lists, whole on the engine: how many of l's items x have x * 3 + 7 above 1000000 (`l.Count(..)`), by the rows of a block, whose
    /// items are worked out in one go: BLOCKS ("2048,256,64"), ITEMS a list.
    /// </summary>
    private static void Items(string data)
    {
        List<RecordBatch> batches = ListBatches(data, out string from);
        long rows = batches.Sum(static b => (long)b.Length), items = batches.Sum(static b => (long)((ListArray)b.Column(b.Schema.GetFieldIndex("l"))).Values.Length);
        Kaminari.Inazuma.MemoryBatchSource source = new("lists", batches[0].Schema, batches);
        static ScalarExpr Fn(ScalarFunction f, params ScalarExpr[] of) => ScalarExpr.NewFunction(f, Microsoft.FSharp.Collections.ListModule.OfArray(of), LogicalType.Unknown);
        static ScalarExpr Long(long v) => ScalarExpr.NewLiteral(LiteralValue.NewInt64(v));
        ScalarExpr over = ScalarExpr.NewBinary(BinaryOp.Gt, ScalarExpr.NewBinary(BinaryOp.Add, ScalarExpr.NewBinary(BinaryOp.Multiply, ScalarExpr.NewColumn(""), Long(3)), Long(7)), Long(1_000_000));
        (string Name, ScalarExpr Value)[] asked =
        [
            ("count", Fn(ScalarFunction.ListSum, Fn(ScalarFunction.ListEval, ScalarExpr.NewColumn("l"), ScalarExpr.NewCast(over, LogicalTypes.Int32, false)))),
            ("any", ScalarExpr.NewCast(ScalarExpr.NewFunction(ScalarFunction.ListAny, Microsoft.FSharp.Collections.ListModule.OfArray([ScalarExpr.NewColumn("l"), over]), LogicalTypes.Boolean), LogicalTypes.Int32, false)),
            ("where", Fn(ScalarFunction.ListSum, Fn(ScalarFunction.ListFilter, ScalarExpr.NewColumn("l"), over))),
            ("len", ScalarExpr.NewCast(Fn(ScalarFunction.ListLen, ScalarExpr.NewColumn("l")), LogicalTypes.Int64, false)),
            // The lists made are the result.
            ("rows", Fn(ScalarFunction.ListFilter, ScalarExpr.NewColumn("l"), over)),
        ];
        // SORT=<column>: the rows out of a sort by it (what is made of the lists then runs behind the sort).
        LogicalPlan rowsRead = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema);
        if (Environment.GetEnvironmentVariable("SORT") is { Length: > 0 } by) rowsRead = LogicalPlan.NewSort(rowsRead, Microsoft.FSharp.Collections.ListModule.OfArray([new SortOrder(ScalarExpr.NewColumn(by), true, false)]));
        // JOIN=1: the rows out of a merged join, each with its number, which both sides come in the order of.
        Kaminari.Inazuma.MemoryBatchSource? numbers = null;
        if (Env("JOIN", 0) == 1)
        {
            long first = 0;
            Schema numbered = new([new Field("id", Int64Type.Default, false), .. batches[0].Schema.FieldsList], null), alone = new([new Field("number", Int64Type.Default, false)], null);
            List<RecordBatch> left = [], right = [];
            foreach (RecordBatch batch in batches)
            {
                IArrowArray Ids() => new Int64Array(new ArrowBuffer.Builder<long>().AppendRange(Enumerable.Range(0, batch.Length).Select(i => first + i)).Build(PooledArrowAllocator.Instance), ArrowBuffer.Empty, batch.Length, 0, 0);
                left.Add(new(numbered, [Ids(), .. batch.Arrays], batch.Length));
                right.Add(new(alone, [Ids()], batch.Length));
                first += batch.Length;
            }
            source = new("lists", numbered, left, [("id", new Kaminari.Sazanami.Ordering.SortKey())], Kaminari.Inazuma.DeclaredOrder.Trust);
            numbers = new("numbers", alone, right, [("number", new Kaminari.Sazanami.Ordering.SortKey())], Kaminari.Inazuma.DeclaredOrder.Trust);
            rowsRead = LogicalPlan.NewJoin(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema), LogicalPlan.NewScan(LogicalPlanSource.NewSlot(1), numbers.Schema),
                Microsoft.FSharp.Collections.ListModule.OfArray([ScalarExpr.NewColumn("id")]), Microsoft.FSharp.Collections.ListModule.OfArray([ScalarExpr.NewColumn("number")]), JoinKind.Inner,
                Microsoft.FSharp.Core.FSharpOption<string>.None, JoinKeyCoalescing.KeepBoth, false, false);
        }
        SourceBinding[] sources = numbers is null ? [SourceBinding.NewTable(source)] : [SourceBinding.NewTable(source), SourceBinding.NewTable(numbers)];
        foreach (var (name, value) in asked)
        {
            LogicalPlan plan = LogicalPlan.NewProject(rowsRead, Microsoft.FSharp.Collections.ListModule.OfArray([Tuple.Create("s",
                name == "rows" ? value : ScalarExpr.NewAggregation(AggKind.Sum, Microsoft.FSharp.Core.FSharpOption<ScalarExpr>.Some(value), false))]));
            foreach (string o in (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(','))
            {
                foreach (int block in (Environment.GetEnvironmentVariable("BLOCKS") ?? "2048,256,64").Split(',').Select(int.Parse))
                foreach (int most in (Environment.GetEnvironmentVariable("MITEMS") ?? "1048576").Split(',').Select(int.Parse))
                {
                    var query = Kaminari.Inazuma.CompiledQuery.Create(plan, sources, new(Threads: int.Parse(o), BlockRows: block, MorselItems: most));
                    List<double> times = [];
                    for (var w = Stopwatch.StartNew(); w.Elapsed.TotalSeconds < 2 || times.Count < 6;)
                    {
                        long t = Stopwatch.GetTimestamp();
                        using (Kaminari.Inazuma.IBatchStream stream = query.Execute()) while (stream.ReadNextRecordBatch() is { } batch) batch.Dispose();
                        times.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds);
                    }
                    double median = times.Order().ElementAt(times.Count / 2);
                    Console.WriteLine($"items {name,-6} {from}, {rows} rows  T{o,-3} blocks of {block,5} rows, morsels of {most,10} items  {median,8:F2} ms  {median * 1e6 / items,6:F3} ns/item");
                }
            }
        }
    }

    // ---- vectors ---------------------------------------------------------------------------------------------------------------

    // ROWS vectors of DIMS floats against one written out: SQL whole on the engine, beside .NET's kernel over the same memory on one thread.
    private static void Vectors()
    {
        int rows = Env("ROWS", 100_000), dims = Env("DIMS", 768), size = Env("BATCH", 8192);
        Schema schema = new([new Field("id", Int64Type.Default, false), new Field("v", new ListType(FloatType.Default), true)], null);
        List<RecordBatch> batches = [];
        var pool = PooledArrowAllocator.Instance;
        Random random = new(1);
        for (int first = 0; first < rows; first += size)
        {
            int n = Math.Min(size, rows - first);
            ArrowBuffer.Builder<long> ids = new(n);
            ArrowBuffer.Builder<int> offsets = new(n + 1);
            ArrowBuffer.Builder<float> values = new(n * dims);
            offsets.Append(0);
            for (int r = 0; r < n; r++)
            {
                ids.Append(first + r);
                for (int j = 0; j < dims; j++) values.Append(random.NextSingle() - 0.5f);
                offsets.Append((r + 1) * dims);
            }
            ArrayData child = new(FloatType.Default, n * dims, 0, 0, [ArrowBuffer.Empty, values.Build(pool)]);
            batches.Add(new(schema, [new Int64Array(ids.Build(pool), ArrowBuffer.Empty, n, 0, 0), new ListArray(new ArrayData(schema.GetFieldByName("v").DataType, n, 0, 0, [ArrowBuffer.Empty, offsets.Build(pool)], [child]))], n));
        }
        float[] looked = [.. Enumerable.Range(0, dims).Select(_ => random.NextSingle() - 0.5f)];
        string text = "[" + string.Join(", ", looked.Select(static x => x.ToString("F8", System.Globalization.CultureInfo.InvariantCulture))) + "]";
        double gigabytes = 4.0 * rows * dims / 1e9;
        foreach (string measure in (string[])["distance", "cosine_distance", "inner_product"])
        {
            float least = 0;
            Report($"kernel {measure}", 1, () =>
            {
                foreach (RecordBatch batch in batches)
                {
                    ReadOnlySpan<float> all = ((FloatArray)((ListArray)batch.Column(1)).Values).Values;
                    for (int r = 0; r < batch.Length; r++)
                    {
                        ReadOnlySpan<float> v = all.Slice(r * dims, dims);
                        least = Math.Min(least, measure switch { "distance" => System.Numerics.Tensors.TensorPrimitives.Distance<float>(v, looked), "inner_product" => System.Numerics.Tensors.TensorPrimitives.Dot<float>(v, looked), _ => 1 - System.Numerics.Tensors.TensorPrimitives.CosineSimilarity<float>(v, looked) });
                    }
                }
            });
        }
        Kaminari.Samidare.Sql.SqlCatalog catalog = new();
        catalog.Register("docs", new Kaminari.Inazuma.MemoryBatchSource("docs", schema, batches));
        // The same vectors, PARTS (4) of them a row in a list, beside one of their own.
        int parts = Env("PARTS", 4);
        IArrowType vector = schema.GetFieldByName("v").DataType;
        Schema grouped = new([new Field("v", vector, true), new Field("vs", new ListType(vector), true)], null);
        List<RecordBatch> groups = [];
        foreach (RecordBatch batch in batches)
        {
            int n = batch.Length / parts;
            ArrowBuffer.Builder<int> offsets = new(n + 1);
            for (int r = 0; r <= n; r++) offsets.Append(r * parts);
            groups.Add(new(grouped, [new ListArray(batch.Column(1).Data.Slice(0, n)), new ListArray(new ArrayData(grouped.GetFieldByName("vs").DataType, n, 0, 0, [ArrowBuffer.Empty, offsets.Build(pool)], [batch.Column(1).Data]))], n));
        }
        catalog.Register("parts", new Kaminari.Inazuma.MemoryBatchSource("parts", grouped, groups));
        (string Name, string Sql)[] asked =
        [
            ("sum of the lengths", "SELECT sum(len(v)) FROM docs"),
            ("least distance", $"SELECT min(list_distance(v, {text}::REAL[])) FROM docs"),
            ("least cosine distance", $"SELECT min(list_cosine_distance(v, {text}::REAL[])) FROM docs"),
            ("nearest 10", $"SELECT id, list_distance(v, {text}::REAL[]) AS d FROM docs ORDER BY d LIMIT 10"),
            ("nearest 10, of DOUBLEs", $"SELECT id, list_distance(v, {text}) AS d FROM docs ORDER BY d LIMIT 10"),
            ("nearest 10 to a row's", "SELECT x.id, list_distance(x.v, y.v) AS d FROM docs x CROSS JOIN (SELECT v FROM docs WHERE id = 7) y ORDER BY d LIMIT 10"),
            ("nearest 10 to a row's, sized", $"SELECT x.id, array_distance(x.v::REAL[{dims}], y.v::REAL[{dims}]) AS d FROM docs x CROSS JOIN (SELECT v FROM docs WHERE id = 7) y ORDER BY d LIMIT 10"),
            ("nearest 10 to 4 rows'", "SELECT x.id, list_distance(x.v, y.v) AS d FROM docs x CROSS JOIN (SELECT v FROM docs WHERE id < 4) y ORDER BY d LIMIT 10"),
            ("in a lambda, to the row's", "SELECT sum(len(list_filter(vs, x -> list_distance(x, v) < 1))) FROM parts"),
            ("in a lambda, to one", $"SELECT sum(len(list_filter(vs, x -> list_distance(x, {text}::REAL[]) < 1))) FROM parts"),
        ];
        foreach (var (name, sql) in asked)
        {
            if (Environment.GetEnvironmentVariable("ONLY") is { } only && !name.Contains(only)) continue;
            foreach (int threads in (Environment.GetEnvironmentVariable("T") ?? "1,16").Split(',').Select(int.Parse))
            {
                long start = Stopwatch.GetTimestamp();
                var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, Backend.Instance, sql);
                double planned = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
                start = Stopwatch.GetTimestamp();
                var query = Kaminari.Inazuma.CompiledQuery.Create(plan, sources, new(Threads: threads), inOrder);
                double bound = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
                Report(name, threads, () =>
                {
                    using Kaminari.Inazuma.IBatchStream stream = query.Execute();
                    while (stream.ReadNextRecordBatch() is { } batch) batch.Dispose();
                }, $"planned {planned:F1} ms, bound {bound:F1} ms");
            }
        }

        void Report(string name, int threads, Action run, string more = "")
        {
            List<double> times = [];
            for (var w = Stopwatch.StartNew(); w.Elapsed.TotalSeconds < 1.5 || times.Count < 5;)
            {
                long t = Stopwatch.GetTimestamp();
                run();
                times.Add(Stopwatch.GetElapsedTime(t).TotalMilliseconds);
            }
            double median = times.Skip(times.Count / 3).Order().ElementAt((times.Count - times.Count / 3) / 2);
            Console.WriteLine($"vectors {name,-24} {rows} x {dims}  T{threads,-3} {median,9:F2} ms  {gigabytes / median * 1e3,6:F1} GB/s  {more}");
        }
    }

    // ---- sum ---------------------------------------------------------------------------------------------------------------

    private static void Sum(string data)
    {
        List<RecordBatch> batches = ListBatches(data, out string from);
        Lists[] lists = [.. batches.Select(Open)];
        long rows = batches.Sum(static b => (long)b.Length);
        int block = s_blockRows;
        Console.WriteLine($"sum: {rows} rows of {from}");
        void Blocks(State s, int unit, Action<State, IntPtr, IntPtr, int> sums)
        {
            Lists l = lists[unit];
            for (int start = 0; start < l.Rows; start += block)
            {
                sums(s, (IntPtr)(l.Offsets + start), (IntPtr)l.Items, Math.Min(block, l.Rows - start));
                s.Scratch.Reset();
            }
        }
        static long Total(long* sums, int n)
        {
            long total = 0;
            for (int i = 0; i < n; i++) total += sums[i];
            return total;
        }
        Time("sum(list_sum(l))", rows, lists.Length,
            new Arm("a vector call a list", (s, u) => Blocks(s, u, static (s, o, v, n) =>
            {
                int* offsets = (int*)o; long* items = (long*)v, sums = s.Scratch.RentPointer<long>(n);
                for (int r = 0; r < n; r++)
                {
                    long* at = items + offsets[r], end = items + offsets[r + 1];
                    Vector256<long> sum = Vector256<long>.Zero;
                    for (; at + 4 <= end; at += 4) sum += Vector256.Load(at);
                    long rest = Vector256.Sum(sum);
                    for (; at < end; at++) rest += *at;
                    sums[r] = rest;
                }
                s.Sum += Total(sums, n);
            })),
            new Arm("a scalar loop a list", (s, u) => Blocks(s, u, static (s, o, v, n) =>
            {
                int* offsets = (int*)o; long* items = (long*)v, sums = s.Scratch.RentPointer<long>(n);
                for (int r = 0; r < n; r++)
                {
                    long sum = 0;
                    for (int i = offsets[r]; i < offsets[r + 1]; i++) sum += items[i];
                    sums[r] = sum;
                }
                s.Sum += Total(sums, n);
            })),
            new Arm("owners, a grouped add", (s, u) => Blocks(s, u, static (s, o, v, n) =>
            {
                int* offsets = (int*)o; long* items = (long*)v + offsets[0], sums = s.Scratch.RentPointer<long>(n);
                int count = offsets[n] - offsets[0];
                int* owners = s.Scratch.RentPointer<int>(count);
                for (int r = 0; r < n; r++) new Span<int>(owners + (offsets[r] - offsets[0]), offsets[r + 1] - offsets[r]).Fill(r);
                new Span<long>(sums, n).Clear();
                for (int i = 0; i < count; i++) sums[owners[i]] += items[i];
                s.Sum += Total(sums, n);
            })));
    }

    // ---- key ---------------------------------------------------------------------------------------------------------------

    /// <summary>
    /// A map of strings to Int32 as bytes that compare as the maps do: an entry after a 2 (a null entry would be a 1), the map's
    /// end a 0 (so a map comes before those it starts); a field after a 1 (null: a 0 alone); a string with each 0 as 0 255 and
    /// 0 0 at its end; a number with its sign bit turned, the high byte first.
    /// </summary>
    private static int Ordered(Int128* keys, int* values, int start, int end, byte* to)
    {
        byte* at = to;
        for (int i = start; i < end; i++)
        {
            *(ushort*)at = 0x0102;
            at += 2;
            byte* view = (byte*)(keys + i);
            int length = *(int*)view; // (the keys here are short: in their views, which end in zeros)
            ulong low = *(ulong*)(view + 4), high = *(uint*)(view + 12);
            ulong lowText = length >= 8 ? low : low | ~0UL << (length * 8), highText = length >= 8 ? high | ~0UL << ((length - 8) * 8) : ~0UL;
            if (((((lowText - 0x0101010101010101UL) & ~lowText) | ((highText - 0x0101010101010101UL) & ~highText)) & 0x8080808080808080UL) == 0 || !new ReadOnlySpan<byte>(view + 4, length).Contains((byte)0))
            {
                // No zero in it: twelve bytes at once, the end and the value's first byte and the value over what is past its length.
                *(ulong*)at = low;
                *(uint*)(at + 8) = (uint)high;
                at += length;
                *(ulong*)at = 0x010000UL | (ulong)BinaryPrimitives.ReverseEndianness((uint)values[i] ^ 0x8000_0000u) << 24;
                at += 7;
                continue;
            }
            at = Escaped(view + 4, length, values[i], at);
        }
        *at++ = 0;
        return (int)(at - to);
    }

    /// <summary>The same map as bytes that tell maps apart and keep no order: the entries' count, then each key's length and bytes, a byte for its value's validity and the value.</summary>
    private static int Prefixed(Int128* keys, int* values, int start, int end, byte* to)
    {
        byte* at = to;
        *(int*)at = end - start;
        at += 4;
        for (int i = start; i < end; i++)
        {
            byte* view = (byte*)(keys + i);
            int length = *(int*)view;
            *(int*)at = length;
            *(ulong*)(at + 4) = *(ulong*)(view + 4); // (twelve bytes at once: the next write is over what is past its length)
            *(uint*)(at + 12) = *(uint*)(view + 12);
            at += 4 + length;
            *at++ = 1;
            *(int*)at = values[i];
            at += 4;
        }
        return (int)(at - to);
    }

    // A key with a zero in it, byte by byte.
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static byte* Escaped(byte* key, int length, int value, byte* at)
    {
        ReadOnlySpan<byte> text = new(key, length);
        int zero;
            while ((zero = text.IndexOf((byte)0)) >= 0)
            {
                text[..zero].CopyTo(new Span<byte>(at, zero));
                at += zero;
                *at++ = 0;
                *at++ = 255;
                text = text[(zero + 1)..];
            }
            text.CopyTo(new Span<byte>(at, text.Length));
            at += text.Length;
            *at++ = 0;
            *at++ = 0;
            *at++ = 1;
            BinaryPrimitives.WriteUInt32BigEndian(new Span<byte>(at, 4), (uint)value ^ 0x8000_0000u);
            at += 4;
        return at;
    }

    private static Int128 View(byte* bytes, int length, int offset)
    {
        if (length > 12) return new Int128((ulong)(uint)offset << 32, (uint)length | (ulong)*(uint*)bytes << 32);
        Int128 view = 0;
        byte* v = (byte*)&view;
        *(int*)v = length;
        if (length <= 12) new ReadOnlySpan<byte>(bytes, length).CopyTo(new Span<byte>(v + 4, length));
        else
        {
            *(int*)(v + 4) = *(int*)bytes;
            *(int*)(v + 12) = offset;
        }
        return view;
    }

    private static void Key(string data)
    {
        List<RecordBatch> batches = Read(data, Env("ENTRIES", 8) == 64 ? "nest64" : "nest");
        Maps[] maps = [.. batches.Select(OpenMap)];
        long rows = batches.Sum(static b => (long)b.Length);
        int block = s_blockRows, most = Env("ENTRIES", 8) * (2 + 12 * 2 + 2 + 5 + 8) + 24; // the bytes of a map's key at most
        IArrowType[] types = [BinaryViewType.Default], numbers = [Int32Type.Default];

        // The bytes that keep the order, of every row, held: what a string key of those bytes would be.
        (nint Views, nint Bytes, long Length)[] held = new (nint, nint, long)[maps.Length];
        long keyBytes = 0;
        for (int b = 0; b < maps.Length; b++)
        {
            Maps m = maps[b];
            byte* bytes = (byte*)NativeMemory.Alloc((nuint)((long)m.Rows * most));
            Int128* views = (Int128*)NativeMemory.Alloc((nuint)m.Rows, 16);
            int at = 0;
            for (int r = 0; r < m.Rows; r++)
            {
                int length = Ordered(m.Keys, m.Values, m.Offsets[r], m.Offsets[r + 1], bytes + at);
                views[r] = View(bytes + at, length, at);
                at += length;
            }
            held[b] = ((nint)views, (nint)bytes, at);
            keyBytes += at;
        }
        Console.WriteLine($"key: {rows} rows, a key of {keyBytes / (double)rows:F1} bytes as it is ordered");

        nint[] numbersOf = [.. batches.Select(static b => (nint)Pin<int>(((Int32Array)b.Column(b.Schema.GetFieldIndex("g"))).ValueBuffer))];
        void Count(State s, ReadOnlySpan<ColumnBlock> keys, IArrowType[] of, int n)
        {
            Span<int> groups = s.Scratch.Rent<int>(n);
            s.Groups.Assign(keys, of, groups, s.Scratch);
            if (s.Counts.Length < s.Groups.Count) System.Array.Resize(ref s.Counts, Math.Max(s.Groups.Count, s.Counts.Length * 2));
            int[] counts = s.Counts;
            foreach (int g in groups) counts[g]++;
        }
        void Begin(State s) { s.Groups = new(1); System.Array.Clear(s.Counts); }
        void End(State s)
        {
            if (s.Groups is null) return;
            long sum = 0;
            for (int g = 0; g < s.Groups.Count; g++) sum += (long)s.Counts[g] * s.Counts[g];
            // (Of one thread: the groups and their counts squared; of more, the batches a thread took decide.)
            if (s_threads == 1) (s.Sum, s.Rows) = (s.Sum + sum, s.Rows + s.Groups.Count);
            s.Groups.Dispose();
            s.Groups = null;
        }
        int keyRows = Env("KEYB", block); // the rows encoded and grouped at once
        Arm Encoded(string name, bool ordered, bool grouped = true) => new(name, (s, u) =>
        {
            Maps m = maps[u];
            for (int start = 0; start < m.Rows; start += keyRows)
            {
                int n = Math.Min(keyRows, m.Rows - start);
                byte* bytes = s.Scratch.RentPointer<byte>(n * most);
                Int128* views = s.Scratch.RentPointer<Int128>(n);
                int at = 0;
                for (int r = 0; r < n; r++)
                {
                    int length = ordered ? Ordered(m.Keys, m.Values, m.Offsets[start + r], m.Offsets[start + r + 1], bytes + at) : Prefixed(m.Keys, m.Values, m.Offsets[start + r], m.Offsets[start + r + 1], bytes + at);
                    views[r] = View(bytes + at, length, at);
                    at += length;
                }
                BytesBuffer buffer = new(bytes, at);
                ColumnBlock key = ColumnBlock.Flat(StorageType.Views, views, null, n);
                key.Buffers = &buffer;
                key.BufferCount = 1;
                if (grouped) Count(s, new(in key), types, n);
                s.Scratch.Reset();
            }
        }, End, Begin);
        IArrowType[] hashes = [UInt64Type.Default];
        Time("GROUP BY m", rows, maps.Length,
            new Arm("a string of those bytes", (s, u) =>
            {
                Maps m = maps[u];
                for (int start = 0; start < m.Rows; start += block)
                {
                    int n = Math.Min(block, m.Rows - start);
                    BytesBuffer buffer = new((byte*)held[u].Bytes, held[u].Length);
                    ColumnBlock key = ColumnBlock.Flat(StorageType.Views, (Int128*)held[u].Views + start, null, n);
                    key.Buffers = &buffer;
                    key.BufferCount = 1;
                    Count(s, new(in key), types, n);
                    s.Scratch.Reset();
                }
            }, End, Begin),
            Encoded("encoded in order", ordered: true),
            Encoded("encoded with lengths", ordered: false),
            Encoded("(encoded in order only)", ordered: true, grouped: false),
            new Arm("(a hash of it: a bound)", (s, u) =>
            {
                // Never the real thing (two maps of one hash would be one group): what reading the entries where they lie costs at least.
                Maps m = maps[u];
                for (int start = 0; start < m.Rows; start += block)
                {
                    int n = Math.Min(block, m.Rows - start);
                    ulong* hash = s.Scratch.RentPointer<ulong>(n);
                    for (int r = 0; r < n; r++)
                    {
                        ulong h = 0x243F_6A88_85A3_08D3UL;
                        for (int i = m.Offsets[start + r]; i < m.Offsets[start + r + 1]; i++)
                        {
                            ulong* view = (ulong*)(m.Keys + i);
                            h = (h ^ view[0]) * 0xFF51_AFD7_ED55_8CCDUL;
                            h = (h ^ view[1] ^ (ulong)(uint)m.Values[i]) * 0x9E37_79B9_7F4A_7C15UL;
                            h ^= h >> 29;
                        }
                        hash[r] = h;
                    }
                    ColumnBlock key = ColumnBlock.Flat(StorageType.UInt64, hash, null, n);
                    Count(s, new(in key), hashes, n);
                    s.Scratch.Reset();
                }
            }, End, Begin),
            new Arm("(the number g)", (s, u) =>
            {
                Maps m = maps[u];
                int* g = (int*)numbersOf[u];
                for (int start = 0; start < m.Rows; start += block)
                {
                    int n = Math.Min(block, m.Rows - start);
                    ColumnBlock key = ColumnBlock.Flat(StorageType.Int32, g + start, null, n);
                    Count(s, new(in key), numbers, n);
                    s.Scratch.Reset();
                }
            }, End, Begin));
    }
}
