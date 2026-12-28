using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files.IO;
using Microsoft.FSharp.Core;

namespace Kaminari.Seseragi.Files.Orc;

// Rows filtered while their columns are decoded, in stages: the parts of the filter and the tests handed in beside it one behind another, those of the columns that cost the
// least first, each stage's columns decoded for the rows left by those before it, and last the columns no one filters by. Row groups without a row left are passed over by
// their positions; of the others a column lays out the rows left alone.
public sealed partial class OrcReader
{
    private Stages? _stages; // null: every column is decoded, then the rows filtered (nothing is left to decode behind the filter)
    private long _groupsPassedOver;

    /// <summary>The row groups, counted a column each, that columns decoded behind the filter passed over (for tests).</summary>
    internal long GroupsPassedOver => Interlocked.Read(ref _groupsPassedOver);

    /// <summary>How the rows are filtered: columns by their places in the batches decoded.</summary>
    /// <param name="Steps">The stages, in order; the last one's columns are those that nothing filters by.</param>
    /// <param name="Output">The columns delivered, in order.</param>
    private sealed record Stages(Stage[] Steps, int[] Output);

    /// <summary>A stage: the columns decoded in it, and what is then asked of the rows, of these columns and those decoded before.</summary>
    /// <param name="Columns">The columns, none of them of a stage before.</param>
    /// <param name="Program">Parts of the filter; null: none.</param>
    /// <param name="Arguments">The columns it reads, each with the fields below it.</param>
    /// <param name="Tests">The tests, each with its columns.</param>
    private sealed record Stage(int[] Columns, FilterProgram? Program, (int Column, string[] Fields)[] Arguments, (IRowTest Test, int[] Columns)[] Tests)
    {
        public bool Reads(int column) => Arguments.Any(a => a.Column == column) || Tests.Any(t => t.Columns.Contains(column));
    }

    /// <summary>
    /// The columns decoded, of <paramref name="decoded"/> (those selected and the filter's) and the tests' of <paramref name="full"/>, set up in stages where a column is
    /// left to decode behind a part of the filter or a test.
    /// </summary>
    private Schema Staged(Schema decoded, Schema full)
    {
        if (_filter?.Program is { Columns.Count: 0 }) return decoded; // (true or false on every row)
        // The filter's parts by what their dearest column costs, and the tests that this file's columns can answer behind those of their cost. (A filter whose parts are all of
        // one cost is asked as it was made: it may list many values.)
        List<(int Rank, FilterProgram? Program, IRowTest? Test, HashSet<string> Columns)> asked = [];
        if (_filter?.Program is { } whole)
        {
            IGrouping<int, ScalarExpr>[] parts = [.. FilterShapes.conjuncts(_options.Filter!).GroupBy(p => ScalarExprOps.collectColumns(p).Select(Cost).DefaultIfEmpty(0).Max()).OrderBy(static g => g.Key)];
            foreach (IGrouping<int, ScalarExpr> part in parts)
            {
                FSharpOption<FilterProgram>? lowered = parts.Length == 1 ? whole : FilterLowering.lower(full, part.Aggregate(static (a, b) => ScalarExpr.NewBinary(BinaryOp.And, a, b))).Program;
                // (What is not lowered is left to whoever filters the rows again.)
                if (lowered?.Value is { Columns.Count: > 0 } program) asked.Add((2 * part.Key, program, null, [.. program.Columns.Select(static c => c.Path[0])]));
                else if (lowered is not null) return decoded; // true or false on every row
            }
        }
        HashSet<string> filtered = [.. asked.SelectMany(static a => a.Columns)], selected = [.. Schema.FieldsList.Select(static f => f.Name)];
        IRowTest[] tests = [.. _options.RowTests.Where(t => t.Asks && t.Columns.Zip(t.Types).All(c => c.First != _options.RowIndexColumn && full.GetFieldIndex(c.First) is >= 0 and var at && ArrowTypes.SameType(full.FieldsList[at].DataType, c.Second)))];
        // A test saves what is decoded behind it: where every column selected is the filter's or a test's, it is asked only of the filter's own.
        if (selected.All(c => filtered.Contains(c) || tests.Any(t => t.Columns.Contains(c)))) tests = selected.All(filtered.Contains) ? [] : [.. tests.Where(t => t.Columns.All(filtered.Contains))];
        asked.AddRange(tests.Select(t => (2 * t.Columns.Max(Cost) + 1, (FilterProgram?)null, (IRowTest?)t, new HashSet<string>(t.Columns))));
        if (asked.Count == 0) return decoded;
        var batch = new Schema([.. full.FieldsList.Where(f => selected.Contains(f.Name) || asked.Any(a => a.Columns.Contains(f.Name)))], full.Metadata);
        List<Stage> steps = [];
        HashSet<string> had = [];
        foreach (var step in asked.GroupBy(static a => a.Rank).OrderBy(static g => g.Key))
        {
            FilterProgram? program = step.First().Program;
            steps.Add(new Stage(Places([.. step.SelectMany(static a => a.Columns)]), program, [.. program?.Columns.Select(c => (batch.GetFieldIndex(c.Path[0]), c.Path[1..])) ?? []],
                [.. step.Select(static a => a.Test).OfType<IRowTest>().Select(t => (t, t.Columns.Select(c => batch.GetFieldIndex(c)).ToArray()))]));
        }
        int[] rest = Places(selected);
        if (steps.Count == 1 && rest.Length == 0) return decoded; // nothing is left to decode
        if (rest.Length > 0) steps.Add(new Stage(rest, null, [], []));
        _stages = new Stages([.. steps], [.. Schema.FieldsList.Select(f => batch.GetFieldIndex(f.Name))]);
        return batch;

        // The places of columns not decoded before.
        int[] Places(HashSet<string> columns)
        {
            int[] places = [.. Enumerable.Range(0, batch.FieldsList.Count).Where(c => columns.Contains(batch.FieldsList[c].Name) && !had.Contains(batch.FieldsList[c].Name))];
            had.UnionWith(columns);
            return places;
        }

        // What a column costs to decode, beside others: numbers and dates; decimals, a varint each; strings and whatever is nested. (One the file
        // does not hold is of a part of the filter that is not lowered.)
        int Cost(string column) => full.GetFieldByName(column)?.DataType switch
        {
            Decimal128Type => 1,
            FixedWidthType and not FixedSizeBinaryType => 0,
            _ => 2,
        };
    }

    /// <summary>
    /// The share of the rows decoded from which on a column lays out all of them, to be filtered, rather than the rows kept alone.
    /// </summary>
    internal const double PickedBelow = 0.5;

    /// <summary>A part of a stripe's rows on its way through the stages: the rows left, and the columns decoded of them.</summary>
    private sealed class Piece(OrcRun[] runs, int columns) : IDisposable
    {
        /// <summary>What is decoded of the stripe: the groups that hold a row left.</summary>
        public OrcRun[] Runs { get; set; } = runs;

        /// <summary>The rows left, by their numbers in the stripe, where they are few of <see cref="Runs"/> (<see cref="PickedBelow"/>); null: most of them, or all.</summary>
        public NativeArray<int>? Kept { get; set; }

        /// <summary>The rows left, a bit for each of <see cref="Runs"/>, where they are most of them; null: few, or all.</summary>
        public NativeArray<ulong>? Mask { get; set; }

        /// <summary>The rows of <see cref="Runs"/>.</summary>
        public int Rows => Runs.Sum(static r => r.Rows);

        /// <summary>How many rows are left.</summary>
        public int Count { get; set; } = runs.Sum(static r => r.Rows);

        /// <summary>The columns decoded, of the rows left.</summary>
        public IArrowArray?[] Arrays { get; } = new IArrowArray?[columns];

        public void Dispose()
        {
            Kept?.Dispose();
            Mask?.Dispose();
            (Kept, Mask) = (null, null);
            foreach (IArrowArray? array in Arrays) array?.Dispose();
            Arrays.AsSpan().Clear();
        }
    }

    /// <summary>
    /// The rows of <paramref name="stripe"/> that are selected and kept, a batch for each of <paramref name="parts"/> of it (runs of its groups), null for one without a row.
    /// The decodes of a stage are done, of every part, before the next one's start: by helpers of the pool and this thread when <paramref name="parallel"/>.
    /// </summary>
    private RecordBatch?[] DeliverStaged(OrcStripe stripe, OrcRun[][] parts, OrcDecoding decoding, DecodeThreads? threads, bool parallel, long order, ref int sideBySide)
    {
        Stages stages = _stages!;
        int numbers = _options.RowIndexColumn is null ? -1 : 0, at = numbers + 1, n = _columns.Length;
        parallel &= threads is not null && (parts.Length > 1 || n > 1);
        decoding.Begin(stripe);
        CheckRoot(decoding, stripe.Runs is null ? [new OrcRun(0, 0, parts[^1][^1].End, -1)] : [.. parts.SelectMany(static p => p)]);
        Piece[] pieces = [.. parts.Select(p => new Piece(p, _batch.FieldsList.Count))];
        var batches = new RecordBatch?[parts.Length];
        try
        {
            if (parallel) Interlocked.Increment(ref sideBySide);
            using WorkBudget.Holding holding = threads?.Work.Hold() ?? default;
            if (_options.Rows is not null || stripe.Groups is not null) Run([.. pieces.Select(p => (Action)(() => Select(stripe, p)))]);
            foreach (Stage stage in stages.Steps)
            {
                List<Action> decodes = [];
                int[] columns = [.. stage.Columns.Where(c => c != numbers)];
                // The dictionaries of a stripe in several parts first, a decode each, for the others to find them loaded.
                if (parts.Length > 1 && pieces.Any(static p => p.Count > 0))
                {
                    foreach (int c in columns)
                    {
                        if (!_columns[c - at].HasDictionary(stripe)) continue;
                        OrcDecoding own = decoding.For(parts.Length * n + c - at);
                        decodes.Add(() => _columns[c - at].LoadDictionaries(own));
                    }
                }
                for (int i = 0; i < pieces.Length; i++)
                {
                    Piece piece = pieces[i];
                    if (piece.Count == 0) continue;
                    foreach (int c in columns)
                    {
                        OrcDecoding own = decoding.For(i * n + c - at);
                        decodes.Add(() => piece.Arrays[c] = Decode(_columns[c - at], own, piece, _batch.FieldsList[c].DataType));
                    }
                    if (stage.Columns.Contains(numbers)) piece.Arrays[numbers] = Numbers(stripe, piece);
                }
                Run(decodes);
                if (stage.Program is not null || stage.Tests.Length > 0) Run([.. pieces.Where(static p => p.Count > 0).Select(p => (Action)(() => Filter(stripe, p, stage)))]);
            }
            for (int i = 0; i < pieces.Length; i++)
            {
                if (pieces[i].Count == 0) continue;
                var output = new IArrowArray[stages.Output.Length];
                for (int c = 0; c < output.Length; c++) (output[c], pieces[i].Arrays[stages.Output[c]]) = (pieces[i].Arrays[stages.Output[c]]!, null);
                batches[i] = new RecordBatch(Schema, output, pieces[i].Count);
            }
            if (stripe.ChunksReused > 0) Interlocked.Add(ref _chunksReused, stripe.ChunksReused);
            return batches;
        }
        finally
        {
            foreach (Piece piece in pieces) piece.Dispose();
        }

        // Every one is done before the first failure is rethrown.
        void Run(IReadOnlyList<Action> bodies)
        {
            if (!parallel || bodies.Count < 2)
            {
                threads?.DecodeStarts();
                try
                {
                    foreach (Action body in bodies) body();
                }
                finally
                {
                    threads?.DecodeEnds();
                }
                return;
            }
            Work[] work = [.. bodies.Select(body => threads!.Decodes.Fork(() =>
            {
                threads.DecodeStarts();
                try
                {
                    body();
                }
                finally
                {
                    threads.DecodeEnds();
                }
            }, order))];
            foreach (Work item in work) threads!.Decodes.Drain(item);
            if (System.Array.Find(work, static w => w.Failure is not null) is { } failed) ExceptionDispatchInfo.Throw(failed.Failure!);
        }

        void Filter(OrcStripe stripe, Piece piece, Stage stage)
        {
            using var words = new NativeArray<ulong>(Masks.Words(piece.Count));
            Span<ulong> mask = words.AsSpan(0, Masks.Words(piece.Count));
            if (stage.Program is { } program) program.Evaluate([.. stage.Arguments.Select(a => ArrowProjection.Below(piece.Arrays[a.Column]!, a.Fields))], piece.Count, mask);
            else Masks.Fill(mask, piece.Count, true);
            foreach (var (test, columns) in stage.Tests)
            {
                if (test.Asks) test.Keep([.. columns.Select(c => piece.Arrays[c]!)], piece.Count, mask);
            }
            // What no one reads from here on is let go.
            Stage[] after = stages.Steps[(System.Array.IndexOf(stages.Steps, stage) + 1)..];
            for (int c = 0; c < piece.Arrays.Length; c++)
            {
                if (stages.Output.Contains(c) || after.Any(s => s.Reads(c))) continue;
                piece.Arrays[c]?.Dispose();
                piece.Arrays[c] = null;
            }
            Narrow(stripe, piece, mask, Masks.Count(mask));
        }
    }

    // Leaves of a piece the rows that are selected, in the groups the stripe's row index leaves.
    private void Select(OrcStripe stripe, Piece piece)
    {
        int words = Masks.Words(piece.Count);
        using var bits = new NativeArray<ulong>(Math.Max(1, 2 * words));
        Span<ulong> mask = bits.AsSpan(0, words);
        Narrow(stripe, piece, mask, SelectedBits(stripe, piece.Runs, mask, stripe.Groups is null ? default : bits.AsSpan(words, words)));
    }

    /// <summary>Leaves of a piece's rows the <paramref name="count"/> that <paramref name="mask"/> holds: of the columns decoded, and of what is decoded next.</summary>
    private void Narrow(OrcStripe stripe, Piece piece, ReadOnlySpan<ulong> mask, int count)
    {
        if (count == piece.Count) return;
        if (count == 0)
        {
            piece.Dispose();
            piece.Count = 0;
            return;
        }
        for (int c = 0; c < piece.Arrays.Length; c++)
        {
            if (piece.Arrays[c] is not { } array) continue;
            piece.Arrays[c] = ArrowFilter.Filter(array, mask);
            array.Dispose();
        }
        int decoded = piece.Rows;
        if (piece.Kept is null && count >= decoded * PickedBelow)
        {
            // Most of them: the rows of the runs stay marked where they were.
            var most = new NativeArray<ulong>(Masks.Words(decoded));
            Span<ulong> marks = most.AsSpan(0, Masks.Words(decoded));
            if (piece.Mask is { } marked) Deposit(mask, marked.AsSpan(0, marks.Length), marks);
            else mask.CopyTo(marks);
            piece.Mask?.Dispose();
            (piece.Mask, piece.Count) = (most, count);
            return;
        }
        var kept = new NativeArray<int>(count);
        Span<int> rows = kept.AsSpan(0, count);
        if (piece.Kept is { } held)
        {
            ReadOnlySpan<int> before = held.AsSpan(0, piece.Count);
            int next = 0;
            for (int row = Masks.NextSet(mask, 0, piece.Count); row < piece.Count; row = Masks.NextSet(mask, row + 1, piece.Count)) rows[next++] = before[row];
        }
        else if (piece.Mask is { } marked)
        {
            using var both = new NativeArray<ulong>(Masks.Words(decoded));
            Span<ulong> marks = both.AsSpan(0, Masks.Words(decoded));
            Deposit(mask, marked.AsSpan(0, marks.Length), marks);
            Numbered(marks, piece.Runs, rows);
        }
        else Numbered(mask, piece.Runs, rows);
        piece.Kept?.Dispose();
        piece.Mask?.Dispose();
        (piece.Kept, piece.Mask, piece.Count) = (kept, null, count);
        piece.Runs = stripe.Seek is null ? [piece.Runs[0] with { End = rows[^1] + 1 }] : Holding(rows, stripe.Seek.Groups);
    }

    // Of the rows `marked`, those that `kept` holds, a bit for each of the marked ones, in order.
    private static void Deposit(ReadOnlySpan<ulong> kept, ReadOnlySpan<ulong> marked, Span<ulong> both)
    {
        int at = 0;
        for (int w = 0; w < both.Length; w++)
        {
            ulong deposited = 0;
            for (ulong bits = marked[w]; bits != 0; bits &= bits - 1, at++)
            {
                if ((kept[at >> 6] >> (at & 63) & 1) != 0) deposited |= bits & (0 - bits);
            }
            both[w] = deposited;
        }
    }

    // The numbers in the stripe of the rows that a mask of the runs' rows holds.
    private static void Numbered(ReadOnlySpan<ulong> mask, OrcRun[] runs, Span<int> rows)
    {
        int next = 0, r = 0;
        long passed = 0; // the rows of the runs before run r
        for (int w = 0; w < mask.Length; w++)
        {
            for (ulong bits = mask[w]; bits != 0; bits &= bits - 1)
            {
                int row = (w << 6) + System.Numerics.BitOperations.TrailingZeroCount(bits);
                while (row - passed >= runs[r].Rows) passed += runs[r++].Rows;
                rows[next++] = (int)(runs[r].Start + row - passed);
            }
        }
    }

    /// <summary>The runs of row groups that hold <paramref name="rows"/>, each ending with the last of them it holds.</summary>
    private OrcRun[] Holding(ReadOnlySpan<int> rows, int groups)
    {
        long stride = _file.RowIndexStride;
        List<OrcRun> runs = [];
        for (int i = 0; i < rows.Length;)
        {
            // From the group of the next row on, as long as the group after holds one too: rows are looked at by whole groups, not one by one.
            int first = (int)(rows[i] / stride), group = first;
            while (true)
            {
                int after = rows[i..].BinarySearch((int)Math.Min(int.MaxValue, (group + 1) * stride));
                i += after < 0 ? ~after : after;
                if (i == rows.Length || rows[i] / stride > group + 1) break;
                group++;
            }
            runs.Add(new OrcRun(first, first * stride, rows[i - 1] + 1, group + 1 < groups ? group + 1 : -1));
        }
        return [.. runs];
    }

    /// <summary>A column of the rows left of a piece.</summary>
    private IArrowArray Decode(OrcColumn column, OrcDecoding decoding, Piece piece, IArrowType type)
    {
        bool picks = piece.Kept is not null && column.Picks, seeking = decoding.Stripe.Seek is not null;
        using var builder = NativeColumnBuilder.Create(type);
        foreach (OrcRun run in piece.Runs)
        {
            if (seeking) decoding.Seek(run);
            if (picks) decoding.Pick(piece.Kept!, piece.Count, run);
            column.Read(decoding, run.Rows, default, builder);
        }
        if (seeking && piece.Kept is not null) Interlocked.Add(ref _groupsPassedOver, Between(piece.Runs));
        IArrowArray decoded = builder.ExportArray();
        if (picks || piece.Kept is null && piece.Mask is null) return decoded;
        try
        {
            if (piece.Kept is not { } kept) return ArrowFilter.Filter(decoded, piece.Mask!.AsSpan(0, Masks.Words(decoded.Length)));
            int rows = decoded.Length;
            using var words = new NativeArray<ulong>(Masks.Words(rows));
            Span<ulong> mask = words.AsSpan(0, Masks.Words(rows));
            mask.Clear();
            int r = 0;
            long before = 0;
            foreach (int row in kept.AsSpan(0, piece.Count))
            {
                while (row >= piece.Runs[r].End) before += piece.Runs[r++].Rows;
                int bit = (int)(before + row - piece.Runs[r].Start);
                mask[bit >> 6] |= 1UL << (bit & 63);
            }
            return ArrowFilter.Filter(decoded, mask);
        }
        finally
        {
            decoded.Dispose();
        }

        // The groups between the first run and the last that none reads.
        long Between(OrcRun[] runs)
        {
            long between = 0;
            for (int i = 1; i < runs.Length; i++) between += runs[i].Group - runs[i - 1].Next;
            return between;
        }
    }

    // The numbers of a piece's rows in the file, as the row index column holds them.
    private IArrowArray Numbers(OrcStripe stripe, Piece piece)
    {
        using var builder = (NativeFixedWidthBuilder<long>)NativeColumnBuilder.Create(Int64Type.Default);
        Span<long> numbers = builder.AppendSlots(piece.Count);
        long first = _starts[stripe.Index] + _options.RowIndexOffset;
        if (piece.Kept is { } kept)
        {
            ReadOnlySpan<int> rows = kept.AsSpan(0, piece.Count);
            for (int i = 0; i < numbers.Length; i++) numbers[i] = first + rows[i];
            return builder.ExportArray();
        }
        int next = 0, at = 0;
        ReadOnlySpan<ulong> mask = piece.Mask is { } marked ? marked.AsSpan(0, Masks.Words(piece.Rows)) : default;
        foreach (OrcRun run in piece.Runs)
        {
            for (int r = 0; r < run.Rows; r++, at++)
            {
                if (mask.IsEmpty || (mask[at >> 6] >> (at & 63) & 1) != 0) numbers[next++] = first + run.Start + r;
            }
        }
        return builder.ExportArray();
    }
}
