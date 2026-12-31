using System.Globalization;
using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Udf;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Windowing;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// A user's method that goes from row to row with a state, given <paramref name="arguments"/>, of which the inputs are the columns <paramref name="inputs"/>. It runs under the culture of
/// whoever bound the query, on whatever thread. Two that are written alike (<paramref name="shown"/>) are one.
/// </summary>
internal sealed class ScannedBy(UserScan method, KeptColumn[] inputs, IUserArgument[] arguments, ScalarExpr shown) : IEquatable<ScannedBy>
{
    private readonly ScalarExpr _shown = shown;

    public KeptColumn[] Inputs => inputs;

    public CultureInfo Culture { get; } = CultureInfo.CurrentCulture;

    public UserScanRun Open() => method.OpenScan(arguments);

    public bool Equals(ScannedBy? other) => other is not null && _shown.Equals(other._shown);

    public override bool Equals(object? obj) => Equals(obj as ScannedBy);

    public override int GetHashCode() => _shown.GetHashCode();
}

// Users' methods with a state: each partition is gone through by one thread, in its order, several partitions side by side.
internal sealed partial class WindowSink
{
    private sealed unsafe partial class WindowWork
    {
        /// <summary>The least rows, about, that are a thread's at a time: a method may take long, however few rows there are.</summary>
        private const int LeastScanned = 64;

        private sealed class Scanner(ScannedBy scan) : IDisposable
        {
            public UserScanRun Calls { get; } = scan.Open();

            public BlockScratch Scratch { get; } = new();

            public void Dispose()
            {
                Calls.Dispose();
                Scratch.Dispose();
            }
        }

        private WindowColumn Scanned(ScannedBy scan, IArrowType type, RowPartitions partitions) =>
            type is BooleanType ? Made(new ValuesColumn<byte>(_rows, nullable: true) { AsBits = true }, column => Scan(scan, partitions, (_, block, order, scratch) =>
            {
                byte* values = scratch.RentPointer<byte>(block.Length);
                Masks.ToBytes(block.Bits, block.Length, new(values, block.Length));
                Scatter(values, block, order, column);
            }))
            : ValueTypes.IsNumeric(type) ? ValueTypes.Visit<Numbered, WindowColumn>(type, new(this, scan, partitions)) : Gathered(scan, type, partitions);

        private readonly struct Numbered(WindowWork work, ScannedBy scan, RowPartitions partitions) : INumericVisitor<WindowColumn>
        {
            public WindowColumn Visit<T>(bool floating) where T : unmanaged, INumber<T>
            {
                WindowWork all = work;
                (ScannedBy by, RowPartitions rows) = (scan, partitions);
                return Made(new ValuesColumn<T>(all._rows, nullable: true), column => all.Scan(by, rows, (_, block, order, _) => Scatter((T*)block.Values, block, order, column)));
            }
        }

        private static void Scatter<T>(T* values, in ColumnBlock block, int* order, ValuesColumn<T> to) where T : unmanaged
        {
            T* all = to.Values;
            byte* valid = to.Valid;
            ulong* there = block.Valid;
            for (int i = 0; i < block.Length; i++)
            {
                bool isThere = there == null || (there[i >> 6] >> (i & 63) & 1) != 0;
                all[order[i]] = isThere ? values[i] : default;
                valid[order[i]] = isThere ? (byte)1 : (byte)0;
            }
        }

        // Texts, lists and objects lie in the order of the partitions, put together of the threads' pieces; each row has its place there.
        private WindowColumn Gathered(ScannedBy scan, IArrowType type, RowPartitions partitions)
        {
            int pieces = Pieces(partitions);
            var gathered = new RowGatherer?[pieces];
            List<RecordBatch> batches = [];
            RecordBatch? whole = null;
            try
            {
                Scan(scan, partitions, (piece, block, _, scratch) => (gathered[piece] ??= new([new(0, type)])).Append(new ReadOnlySpan<ColumnBlock>(in block), block.Length, scratch, share: false));
                foreach (RowGatherer? rows in gathered)
                {
                    if (rows is not null) batches.Add(rows.Take(1));
                }
                whole = RowGatherer.Together(batches, threads);
                KeptRows kept = new(whole);
                result.Hold(kept);
                whole = null;
                RowsColumn column = new(kept.Block(0, 0, kept.Rows, result.Lasting), _rows);
                int* places = column.Rows, order = partitions.Order;
                RowPartitions.Each(kept.Rows, threads, (start, end) =>
                {
                    for (int i = start; i < end; i++) places[order[i]] = i;
                });
                return column;
            }
            finally
            {
                foreach (RowGatherer? rows in gathered) rows?.Dispose();
                if (batches.Count > 1) batches.ForEach(static b => b.Dispose()); // (copied; one alone is the whole)
                whole?.Dispose();
            }
        }

        // (Where the rows are some of many one state goes through them all.)
        private int Pieces(RowPartitions partitions) => _carried is not null ? 1 : (int)(((long)partitions.Rows + PieceRows - 1) / PieceRows);

        private int PieceRows => _carried is not null ? int.MaxValue : Math.Clamp(_rows / (threads * 8), LeastScanned, RowPartitions.ChunkRows);

        private delegate void Taken(int piece, ColumnBlock block, int* order, BlockScratch scratch);

        /// <summary>Calls the method on all rows, and hands what it gives to <paramref name="take"/>: by the number of the piece, blocks of it in their order, with the rows they are of.</summary>
        private void Scan(ScannedBy scan, RowPartitions partitions, Taken take)
        {
            var inputs = new ColumnBlock[scan.Inputs.Length];
            for (int i = 0; i < inputs.Length; i++) inputs[i] = Block(scan.Inputs[i].Register);
            int* starts = partitions.Starts, order = partitions.Order;
            int pieceRows = PieceRows;
            bool goesOn = partitions.Before.Rows > 0;
            if (_carried is not null) Go(0, (Scanner)(_carried.State ??= new Scanner(scan)));
            else WorkGroup.For(0, Pieces(partitions), threads, () => new Scanner(scan), Go, static scanner => scanner.Dispose());

            void Go(int piece, Scanner scanner)
            {
                // The partitions that begin in these places.
                int partition = From((long)piece * pieceRows), last = From((piece + 1L) * pieceRows);
                if (partition == last) return;
                CultureInfo before = CultureInfo.CurrentCulture;
                CultureInfo.CurrentCulture = scan.Culture;
                try
                {
                    for (int at = starts[partition], end = starts[last]; at < end && !stop.IsSet;)
                    {
                        int length = Math.Min(Step, end - at);
                        scanner.Scratch.Reset();
                        Span<ulong> begins = scanner.Scratch.RentMask(length);
                        begins.Clear();
                        for (; partition < last && starts[partition] < at + length; partition++) begins[starts[partition] - at >> 6] |= 1UL << (starts[partition] - at & 63);
                        if (goesOn && at == 0) begins[0] &= ~1UL;
                        Span<ColumnBlock> given = scanner.Scratch.Rent<ColumnBlock>(inputs.Length);
                        for (int i = 0; i < inputs.Length; i++) given[i] = BlockKernels.Take(inputs[i], order + at, length, nullRows: false, scanner.Scratch);
                        take(piece, scanner.Calls.Next(given, begins, length, scanner.Scratch), order + at, scanner.Scratch);
                        at += length;
                    }
                }
                finally
                {
                    CultureInfo.CurrentCulture = before;
                }
            }

            // The number of the first partition that begins at a place or behind it.
            int From(long place)
            {
                if (place >= partitions.Rows) return partitions.Count;
                int found = new ReadOnlySpan<int>(starts, partitions.Count).BinarySearch((int)place);
                return found >= 0 ? found : ~found;
            }
        }
    }
}
