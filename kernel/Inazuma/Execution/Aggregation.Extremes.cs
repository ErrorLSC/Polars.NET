using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

// The least and the greatest value of a group.
internal sealed unsafe partial class AggregateTable
{
    /// <summary>The least or greatest value of an input in each group; what a group without values holds is not read.</summary>
    private abstract class Extremes(AggKind kind, int input) : IDisposable
    {
        public AggKind Kind => kind;

        public int Input => input;

        /// <summary>The bytes of the strings among its states.</summary>
        public virtual long BytesUsed => 0;

        public abstract void Grow(int from, int to);

        public abstract void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch);

        /// <summary>Picks among each state of <paramref name="other"/>, of the same type, and that of its group here.</summary>
        public abstract void Merge(Extremes other, ReadOnlySpan<int> groups, int first);

        public abstract void Reserve(int count, int parts);

        public abstract void Put(Extremes part, int number, int count, int at);

        public abstract ColumnBlock Read(int start, int length, BlockScratch scratch);

        public virtual void Clear()
        {
        }

        public abstract void Reorder(ReadOnlySpan<int> order);

        public abstract void Dispose();
    }

    private sealed class Extremes<T, TPick>(AggKind kind, int input, bool floating) : Extremes(kind, input) where T : unmanaged, INumber<T> where TPick : struct, IExtremum
    {
        private readonly T _identity = TPick.Identity<T>(floating);
        private readonly NativeArray<T> _states = new();

        public override void Grow(int from, int to) => Extend(_states, from, to, _identity);

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch)
        {
            T* values = AggregateKernels.Values<T, T>(block, _identity, scratch);
            if (groups != null) AggregateKernels.Pick<T, TPick>(values, groups, rows, Pointer(_states));
            else _states.At(only) = TPick.Pick(_states.At(only), TPick.Pick(new ReadOnlySpan<T>(values, rows)));
        }

        public override void Reserve(int count, int parts) => _states.Reserve(count);

        public override void Put(Extremes part, int number, int count, int at) => ((Extremes<T, TPick>)part)._states.AsSpan(0, count).CopyTo(_states.AsSpan(at));

        public override void Merge(Extremes other, ReadOnlySpan<int> groups, int first)
        {
            NativeArray<T> others = ((Extremes<T, TPick>)other)._states;
            for (int g = 0; g < groups.Length; g++) _states.At(groups[g]) = TPick.Pick(_states.At(groups[g]), others.At(first + g));
        }

        public override ColumnBlock Read(int start, int length, BlockScratch scratch) => ColumnBlock.Flat(StorageTypes.Of<T>(), Pointer(_states) + start, null, length);

        public override void Reorder(ReadOnlySpan<int> order) => _states.Reorder(order);

        public override void Dispose() => _states.Dispose();
    }

    /// <summary>Of booleans, false below true: kept as the numbers 0 and 1, read as bits.</summary>
    private sealed class BitExtremes(AggKind kind, int input) : Extremes(kind, input)
    {
        private readonly Extremes _numbers = new ExtremesOf(kind, input).Visit<byte>(floating: false);

        public override void Grow(int from, int to) => _numbers.Grow(from, to);

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch)
        {
            // The validity of the rows is kept: a null is no value to pick.
            ColumnBlock numbers = block.Storage == StorageType.Null ? block : BlockKernels.FromBits<byte>(block, scratch);
            _numbers.Add(numbers, groups, only, rows, scratch);
        }

        public override void Merge(Extremes other, ReadOnlySpan<int> groups, int first) => _numbers.Merge(((BitExtremes)other)._numbers, groups, first);

        public override void Reserve(int count, int parts) => _numbers.Reserve(count, parts);

        public override void Put(Extremes part, int number, int count, int at) => _numbers.Put(((BitExtremes)part)._numbers, number, count, at);

        public override ColumnBlock Read(int start, int length, BlockScratch scratch)
        {
            ReadOnlySpan<byte> numbers = _numbers.Read(start, length, scratch).As<byte>();
            int words = Masks.Words(length);
            ulong* bits = scratch.RentPointer<ulong>(words);
            new Span<ulong>(bits, words).Clear(); // set by OR
            // What a group without values holds (the identity) is not read: any bit does.
            for (int i = 0; i < length; i++) bits[i >> 6] |= (ulong)(numbers[i] & 1) << (i & 63);
            return ColumnBlock.Flat(StorageType.Bit, bits, null, length);
        }

        public override void Reorder(ReadOnlySpan<int> order) => _numbers.Reorder(order);

        public override void Dispose() => _numbers.Dispose();
    }

    /// <summary>Of strings and binaries, by their bytes.</summary>
    private sealed class TextExtremes(AggKind kind, int input) : Extremes(kind, input)
    {
        private readonly TextSlots _values = new();
        private readonly bool _greatest = Extrema.IsGreatest(kind);

        public override long BytesUsed => _values.BytesUsed;

        public override void Grow(int from, int to) => _values.Grow(from, to);

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch) => _values.Pick(block, groups, only, _greatest, scratch);

        public override void Merge(Extremes other, ReadOnlySpan<int> groups, int first) => _values.Pick(((TextExtremes)other)._values, groups, first, _greatest);

        public override void Reserve(int count, int parts) => _values.Reserve(count, parts);

        public override void Put(Extremes part, int number, int count, int at) => _values.Put(((TextExtremes)part)._values, number, count, at);

        public override ColumnBlock Read(int start, int length, BlockScratch scratch) => _values.Read(start, length, scratch);

        public override void Reorder(ReadOnlySpan<int> order) => _values.Reorder(order);

        public override void Clear() => _values.Clear();

        public override void Dispose() => _values.Dispose();
    }

    private readonly struct ExtremesOf(AggKind kind, int input) : INumericVisitor<Extremes>, IExtremumVisitor<Extremes>
    {
        public Extremes Visit<T>(bool floating) where T : unmanaged, INumber<T> => Extrema.Visit<ExtremesOf, T, Extremes>(kind, floating, this);

        public Extremes Visit<T, TPick>(bool floating) where T : unmanaged, INumber<T> where TPick : struct, IExtremum => new Extremes<T, TPick>(kind, input, floating);
    }
}

/// <summary>Makes something of numbers and the way the one asked for is picked among them (<see cref="Extrema.Visit"/>).</summary>
internal interface IExtremumVisitor<out TResult>
{
    TResult Visit<T, TPick>(bool floating) where T : unmanaged, INumber<T> where TPick : struct, IExtremum;
}

/// <summary>What the kinds of a least and a greatest value mean, for a grouping and a window alike.</summary>
internal static class Extrema
{
    /// <summary>Whether <paramref name="kind"/>, one of the four, is a greatest value.</summary>
    public static bool IsGreatest(AggKind kind) => kind.IsMax || kind.IsMaxNanLargest;

    /// <summary>Calls <paramref name="visitor"/> with how <paramref name="kind"/>, one of the four or of the three of bits, picks among numbers <typeparamref name="T"/>: without NaN the two orders are one.</summary>
    public static TResult Visit<TVisitor, T, TResult>(AggKind kind, bool floating, TVisitor visitor) where TVisitor : struct, IExtremumVisitor<TResult> where T : unmanaged, INumber<T> =>
        kind.IsBitAnd ? visitor.Visit<T, AggregateKernels.BitsOfAll>(floating)
        : kind.IsBitOr ? visitor.Visit<T, AggregateKernels.BitsOfAny>(floating)
        : kind.IsBitXor ? visitor.Visit<T, AggregateKernels.BitsOfOdd>(floating)
        : kind.IsMin ? visitor.Visit<T, AggregateKernels.Least>(floating)
        : kind.IsMax && floating ? visitor.Visit<T, AggregateKernels.Greatest>(floating)
        : kind.IsMinNanLargest ? floating ? visitor.Visit<T, AggregateKernels.LeastNanLargest>(floating) : visitor.Visit<T, AggregateKernels.Least>(floating)
        : visitor.Visit<T, AggregateKernels.GreatestNanLargest>(floating);
}
