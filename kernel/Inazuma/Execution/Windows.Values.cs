using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Ordering;
using Kaminari.Sazanami.Windowing;

namespace Kaminari.Inazuma.Execution;

// What goes by all the values of a frame, in their order or by how often each comes, or by each of them once.
internal sealed partial class WindowSink
{
    private sealed unsafe partial class WindowWork
    {
        /// <summary>The rows of a frame up to which its values are listed and looked at anew for each row: that takes less than numbering all values of the partition.</summary>
        private const int FewRows = 4;

        private readonly List<((int Input, bool ZerosApart, bool Nulls) Of, ValueNumbers Numbers, bool Kept)> _numbered = []; // of the partitions at hand

        /// <summary>Lets go of what was kept for further functions over the same partitions.</summary>
        public void Forget()
        {
            foreach (var (_, numbers, kept) in _numbered)
            {
                if (!kept) numbers.Dispose();
            }
            _numbered.Clear();
        }

        private FrameLists Lists(Aggregate of, Around around, in ColumnBlock input, ulong* kept) => new(input, _rows, around.Partitions, around.Frames!, kept, ExactExpressions.Text(of.Shown), threads);

        private WindowColumn OfAllValues(WindowFunction function, Around around, in ColumnBlock input, ulong* valid)
        {
            Aggregate of = function.Of;
            AggKind kind = of.Kind;
            RowFrames frames = around.Frames!;
            RowPartitions partitions = around.Partitions;
            bool once = of.Distinct;
            if (kind.IsCount) return Written<uint>(null, column => FrameCounts.Run<FrameDistinct, uint>(partitions, frames, NumbersOf(function, partitions, Block(of.Input), null), static () => new(), NumberCounts.Bytes, column.Values, null, threads));
            IArrowType type = ValueTypes.ValueType(of.InputType);
            // (Structs have no numbers: they are in no order a sort knows.)
            if (!OrderedPrefix.CanImage(type) || frames.Widest <= FewRows && !once)
            {
                ListKernel kernel = ListKernel.Of(kind, type);
                return new FrameKernelColumn(Lists(of, around, input, null), (in lists, scratch) => kernel.Run(once ? ListBlocks.Sort(lists, descending: false, distinct: true, default, scratch) : lists, default, scratch));
            }
            if (kind is AggKind.Mode mode)
            {
                ValueNumbers values = NumbersOf(function, partitions, input, valid);
                // (Each once, the least or the greatest: the first or the last place.)
                if (once) return Placed(values, new(mode.greatest ? 1 : 0, between: false));
                return Rows(input, rows => FrameCounts.Run<FrameMode, int>(partitions, frames, values, () => new(values, mode.greatest), FrameMode.Bytes, rows, null, threads));
            }
            if (kind.IsCounts)
            {
                CountRule counts = Aggregate.RuleOf(kind);
                ValueNumbers values = NumbersOf(function, partitions, input, valid, kept: counts.Statistic == CountStatistic.Histogram);
                switch (counts.Statistic)
                {
                    case CountStatistic.Histogram:
                        return new FrameHistograms(input, _rows, partitions, frames, values, once, threads);
                    case CountStatistic.Entropy:
                        return Doubles(column => FrameCounts.Run<FrameEntropy, double>(partitions, frames, values, () => new(once), NumberCounts.Bytes, column.Values, column.Valid, threads));
                    default:
                        nint places = (nint)values.Places(partitions, _rows, threads), order = (nint)partitions.Order;
                        return Made(new RunsColumn(input, _rows), column =>
                            FrameCounts.Run<FrameFrequent, nint>(partitions, frames, values, () => new(values, (int*)places, (int*)order, counts.Most, once, new(column)), FrameFrequent.Bytes, column.Runs, null, threads));
                }
            }
            QuantileRule rule = Aggregate.QuantileOf(kind);
            ValueNumbers numbers = NumbersOf(function, partitions, input, valid, zerosApart: !once && !rule.Apart);
            if (!rule.Between) return Placed(numbers, rule);
            nint doubles = (nint)ValueTypes.Visit<DoublesOf, DoublesAt>(of.InputType, new(numbers, input, threads)).Values;
            return Doubles(column =>
            {
                if (rule.Apart) FrameCounts.Run<FrameDeviation, double>(partitions, frames, numbers, () => new((double*)doubles, once), FrameDeviation.Bytes, column.Values, column.Valid, threads);
                else FrameCounts.Run<FrameQuantile, double>(partitions, frames, numbers, () => new((double*)doubles, rule, once), PlaceCursor.Bytes, column.Values, column.Valid, threads);
            });

            WindowColumn Placed(ValueNumbers values, QuantileRule rule) =>
                Rows(Block(of.Input), rows => FrameCounts.Run<FramePlaced, int>(partitions, frames, values, () => new(values, rule, once), PlaceCursor.Bytes, rows, null, threads));

            WindowColumn Doubles(Action<ValuesColumn<double>> write) => Made(new ValuesColumn<double>(_rows, nullable: true), write);
        }

        private RunsColumn Ends(WindowFunction function, FrameEnd ends, Around around, in ColumnBlock input, ulong* valid)
        {
            ValueNumbers values = NumbersOf(function, around.Partitions, input, valid, zerosApart: !ends.Once);
            return Made(new RunsColumn(input, _rows), column =>
                FrameCounts.Run<FrameEnds, nint>(around.Partitions, around.Frames!, values, () => new(values, ends.Greatest, ends.Most, ends.Once, new(column)), FrameEnds.Bytes, column.Runs, null, threads));
        }

        // A fold over each value of a frame once. (Apart from those over all of them, so that code is made for the folds alone that are asked for so.)
        private WindowColumn FoldedOnce<TFold, TState, TValue>(WindowFunction function, Around around, TFold fold) where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
        {
            ColumnBlock input = Block(function.Of.Input);
            ValueNumbers numbers = NumbersOf(function, around.Partitions, input, Valid(input));
            return Made(new ValuesColumn<TValue>(_rows, nullable: true), column =>
                FrameCounts.Run<FrameFold<TFold, TState, TValue>, TValue>(around.Partitions, around.Frames!, numbers, () => new(fold, numbers), FrameFold<TFold, TState, TValue>.Bytes, column.Values, column.Valid, threads));
        }

        private readonly struct DoublesAt(double* values)
        {
            public double* Values => values;
        }

        private readonly struct DoublesOf(ValueNumbers numbers, ColumnBlock input, int threads) : INumericVisitor<DoublesAt>
        {
            public DoublesAt Visit<T>(bool floating) where T : unmanaged, INumber<T> => new(numbers.Doubles((T*)input.Values, threads));
        }

        /// <summary>The numbers of an input's values, one for all functions of it over the same partitions: gone with <see cref="Forget"/>, or where they are <paramref name="kept"/> with the rows.</summary>
        private ValueNumbers NumbersOf(WindowFunction function, RowPartitions partitions, in ColumnBlock input, ulong* valid, bool zerosApart = false, bool kept = false)
        {
            zerosApart &= input.Storage is StorageType.Float16 or StorageType.Float32 or StorageType.Float64;
            // (A count of distinct values has nulls for one of them.)
            var of = (function.Of.Input, zerosApart, Nulls: valid == null && input.Valid != null);
            int at = _numbered.FindIndex(n => n.Of == of);
            if (at < 0)
            {
                using SortColumns by = new(_orders[function.Order].PartitionBy.Select(Array), threads), values = new([Array(new(function.Of.Input, ValueTypes.AsViews(function.Of.InputType)))], threads);
                at = _numbered.Count;
                _numbered.Add((of, new(RowPartitions.Of(by.Columns, values.Columns, [new SortKey()], _rows, threads), partitions, input, valid, _rows, zerosApart, threads), false));
            }
            ValueNumbers numbers = _numbered[at].Numbers;
            if (!kept || _numbered[at].Kept) return numbers;
            _numbered[at] = (of, numbers, true);
            result.Hold(numbers);
            return numbers;
        }
    }
}
