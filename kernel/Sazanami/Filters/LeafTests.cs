using System.Collections.Frozen;
using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using static Kaminari.Sazanami.Filters.ValueTests;

namespace Kaminari.Sazanami.Filters;

/// <summary>
/// The test of one filter leaf on the values of a column (never a dictionary or a constant: those are tested on their
/// entries and their value, see <see cref="FilterProgram"/>).
/// </summary>
internal abstract class LeafTest
{
    /// <summary>The leaf's outcome on a null value: true (<c>IsNull</c>) or else null.</summary>
    public virtual bool NullIsTrue => false;

    /// <summary>What a row costs, as <see cref="FilterProgram.Cost"/> counts it.</summary>
    public virtual double Cost => 0;

    /// <summary>Whether each value is looked up in a table of the test's, rather than compared in vectors.</summary>
    public virtual bool LooksUp => false;

    /// <summary>
    /// Sets bit <c>i</c> of <paramref name="mask"/> where the test holds on row <c>i</c> of <paramref name="block"/> (a
    /// flat one) and clears the bits past the last row; the bits of null rows are left to the caller to mask.
    /// </summary>
    public abstract void Run(in ColumnBlock block, BlockScratch scratch, Span<ulong> mask);
}

/// <summary>A test with the same outcome on every value.</summary>
internal sealed class ConstantTest(bool value) : LeafTest
{
    public override void Run(in ColumnBlock block, BlockScratch scratch, Span<ulong> mask) => Masks.Fill(mask, block.Length, value);
}

/// <summary><c>IsNull</c>: false on every value, true on nulls.</summary>
internal sealed class NullTest : LeafTest
{
    public static NullTest Instance { get; } = new();

    public override bool NullIsTrue => true;

    public override void Run(in ColumnBlock block, BlockScratch scratch, Span<ulong> mask) => Masks.Fill(mask, block.Length, false);
}

/// <summary>A test on a boolean column, given by its outcomes on false and on true.</summary>
internal sealed class BooleanTest(bool onFalse, bool onTrue) : LeafTest
{
    public override void Run(in ColumnBlock block, BlockScratch scratch, Span<ulong> mask)
    {
        if (onFalse == onTrue)
        {
            Masks.Fill(mask, block.Length, onTrue);
            return;
        }
        block.Bits.CopyTo(mask);
        if (onFalse) Masks.Not(mask, block.Length);
    }
}

/// <summary>A test of fixed-width values: a column's, or values computed from columns (see <see cref="ExpressionTest"/>).</summary>
internal abstract class NumericLeafTest<T> : LeafTest where T : unmanaged, INumber<T>
{
    /// <summary>Sets bit <c>i</c> of <paramref name="mask"/> where the test holds on <paramref name="values"/>[i]; clears the bits past the last value.</summary>
    public abstract void RunValues(ReadOnlySpan<T> values, BlockScratch scratch, Span<ulong> mask);

    public sealed override void Run(in ColumnBlock block, BlockScratch scratch, Span<ulong> mask) =>
        RunValues(block.As<T>(), scratch, mask);
}

/// <summary>A comparison of fixed-width values with a scalar, by one of the <see cref="ValueTests"/>.</summary>
internal sealed class NumericTest<T, TTest>(T scalar) : NumericLeafTest<T>
    where T : unmanaged, INumber<T>
    where TTest : struct, IValueTest<T>
{
    public override double Cost => NumericTests.CompareCost<T>();

    public override void RunValues(ReadOnlySpan<T> values, BlockScratch scratch, Span<ulong> mask) => CompareKernels.Run<T, TTest>(values, scalar, mask);
}

/// <summary>A test of fixed-width values with the same outcome on every value.</summary>
internal sealed class NumericConstantTest<T>(bool value) : NumericLeafTest<T> where T : unmanaged, INumber<T>
{
    public override void RunValues(ReadOnlySpan<T> values, BlockScratch scratch, Span<ulong> mask) => Masks.Fill(mask, values.Length, value);
}

/// <summary>
/// A test computed on a column's values by a <see cref="ValuePredicate"/> over that one column (an expression of
/// it compared with a scalar, or with another of it): the predicate gives its own outcomes, nulls it computes
/// (a division by zero) included. Run on a dictionary's entries like any leaf.
/// </summary>
internal sealed class ExpressionTest(ValuePredicate predicate) : LeafTest
{
    public ValuePredicate Predicate { get; } = predicate;

    public override bool NullIsTrue => Predicate.NullIsTrue;

    public override double Cost => Predicate.Cost;

    public override void Run(in ColumnBlock block, BlockScratch scratch, Span<ulong> mask) =>
        throw new InvalidOperationException("An expression test gives its outcomes itself (Outcomes).");

    /// <summary>Writes the rows where the predicate is true into <paramref name="t"/>, false into <paramref name="f"/>.</summary>
    public void Outcomes(in ColumnBlock block, BlockScratch scratch, Span<ulong> t, Span<ulong> f) =>
        Predicate.Evaluate(new ValueContext(in block, scratch), t, f);
}

/// <summary>
/// Membership of a fixed-width column in a set of values: a vector equality per value for short lists, else a bit for each whole
/// number between the least and the greatest where they are near one another, or a hash set. Floating values match by the IR's equality (NaN equals NaN, -0 equals 0).
/// </summary>
internal sealed class NumericInListTest<T> : NumericLeafTest<T> where T : unmanaged, INumber<T>
{
    private const int ShortList = 8;
    private readonly T[] _values;          // distinct numbers (NaN apart; -0 and 0 are one, as T's equality has it)
    private readonly bool _nan;            // the list holds NaN
    private readonly FrozenSet<T>? _set;   // for long lists
    private readonly ulong[]? _bits;       // instead, for whole numbers near one another: by the number less the least, and one past them all, clear
    private readonly T _least;

    /// <summary>The numbers a list may span to have bits: 128 KB of them.</summary>
    private const int MostBits = 1 << 20;

    public NumericInListTest(IEnumerable<T> values)
    {
        HashSet<T> numbers = [];
        foreach (T value in values)
        {
            if (T.IsNaN(value)) _nan = true;
            else numbers.Add(value);
        }
        _values = [.. numbers];
        if (_values.Length <= ShortList) return;
        if (T.One / (T.One + T.One) == T.Zero && Unsafe.SizeOf<T>() <= sizeof(ulong)) // whole numbers: a half is none
        {
            (T least, T greatest) = (_values.Min()!, _values.Max()!);
            Int128 span = Int128.CreateSaturating(greatest) - Int128.CreateSaturating(least);
            if (span >= 0 && span < MostBits)
            {
                _least = least;
                _bits = new ulong[((int)span >> 6) + 2];
                foreach (T value in _values)
                {
                    uint at = Apart(value, uint.MaxValue);
                    _bits[at >> 6] |= 1UL << (int)(at & 63);
                }
                return;
            }
        }
        _set = numbers.ToFrozenSet();
    }

    // How far a value is above the least, as its type counts round; at most `most`.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private uint Apart(T value, uint most)
    {
        ulong apart = ulong.CreateTruncating(value - _least);
        if (Unsafe.SizeOf<T>() == 1) apart = (byte)apart;
        else if (Unsafe.SizeOf<T>() == 2) apart = (ushort)apart;
        return (uint)Math.Min(apart, most);
    }

    public override bool LooksUp => _values.Length > ShortList;

    public override double Cost => _bits is not null ? 1 : _set is null ? _values.Length * NumericTests.CompareCost<T>() : 4;

    public override void RunValues(ReadOnlySpan<T> values, BlockScratch scratch, Span<ulong> mask)
    {
        int length = values.Length, words = Masks.Words(length);
        if (_bits is { } bits)
        {
            uint most = (uint)(bits.Length - 1) << 6; // a clear one
            for (int w = 0; w < words; w++)
            {
                int first = w << 6, n = Math.Min(64, length - first);
                ulong word = 0;
                for (int k = 0; k < n; k++)
                {
                    uint at = Apart(values[first + k], most);
                    word |= (bits[at >> 6] >> (int)(at & 63) & 1) << k;
                }
                mask[w] = word;
            }
            return;
        }
        if (_set is { } set)
        {
            for (int w = 0; w < words; w++)
            {
                int first = w << 6, n = Math.Min(64, length - first);
                ulong word = 0;
                for (int k = 0; k < n; k++)
                {
                    T v = values[first + k];
                    bool hit = T.IsNaN(v) ? _nan : set.Contains(v);
                    if (hit) word |= 1UL << k;
                }
                mask[w] = word;
            }
            return;
        }
        Masks.Fill(mask, length, false);
        if (_values.Length == 0 && !_nan) return;
        Span<ulong> hits = scratch.RentMask(length);
        foreach (T value in _values)
        {
            CompareKernels.Run<T, Eq<T>>(values, value, hits);
            Masks.Or(mask[..words], hits);
        }
        if (!_nan) return;
        CompareKernels.Run<T, IsNaN<T>>(values, T.Zero, hits);
        Masks.Or(mask[..words], hits);
    }
}

/// <summary>A test of a string or binary column (Utf8 / Binary, their views, FixedSizeBinary).</summary>
internal sealed unsafe class BytesTest<TTest>(TTest test) : LeafTest where TTest : struct, IBytesTest
{
    // An equality reads the views alone, mostly; the other tests go through the values one by one.
    public override double Cost => typeof(TTest) == typeof(BytesTests.Equal) ? 1 : typeof(TTest) == typeof(BytesTests.Substring) || typeof(TTest) == typeof(BytesTests.Pieces) ? 12 : 6;

    public override void Run(in ColumnBlock block, BlockScratch scratch, Span<ulong> mask)
    {
        switch (block.Storage)
        {
            case StorageType.Offsets:
                BinaryKernels.Offsets(test, new ReadOnlySpan<int>(block.Values, block.Length + 1), block.Buffers[0], block.Length, block.ValidWords, mask);
                break;
            case StorageType.Views:
            {
                var views = new ReadOnlySpan<byte>(block.Values, checked(block.Length * 16));
                if (test is BytesTests.Equal equal) BinaryKernels.ViewsEqual(equal.Literal, views, block.DataBuffers, block.Length, block.ValidWords, mask);
                else BinaryKernels.Views(test, views, block.DataBuffers, block.Length, block.ValidWords, mask);
                break;
            }
            case StorageType.FixedBytes:
                BinaryKernels.Fixed(test, new ReadOnlySpan<byte>(block.Values, checked(block.Length * block.Width)), block.Width, block.Length, block.ValidWords, mask);
                break;
            default:
                throw new InvalidOperationException($"No byte test on {block.Storage} values.");
        }
    }
}

/// <summary>The tests of fixed-width values against scalars, shared by column leaves and computed values.</summary>
internal static class NumericTests
{
    /// <summary>What one comparison costs a row (see <see cref="FilterProgram.Cost"/>): the types no vector holds more.</summary>
    public static double CompareCost<T>() where T : unmanaged => typeof(T) == typeof(Int128) || typeof(T) == typeof(Half) ? 1 : 0.3;

    /// <summary><c>value op scalar</c> in the IR's order (for floating values NaN is the greatest value and equals itself).</summary>
    public static NumericLeafTest<T> Compare<T>(CompareOp op, T scalar, bool floating) where T : unmanaged, INumber<T>
    {
        if (floating && T.IsNaN(scalar))
        {
            return op switch
            {
                CompareOp.Eq or CompareOp.GtEq => new NumericTest<T, IsNaN<T>>(scalar),
                CompareOp.NotEq or CompareOp.Lt => new NumericTest<T, NotNaN<T>>(scalar),
                CompareOp.LtEq => new NumericConstantTest<T>(true),
                _ => new NumericConstantTest<T>(false),
            };
        }
        return op switch
        {
            CompareOp.Eq => new NumericTest<T, Eq<T>>(scalar),
            CompareOp.NotEq => new NumericTest<T, NotEq<T>>(scalar),
            CompareOp.Lt => new NumericTest<T, Lt<T>>(scalar),
            CompareOp.LtEq => new NumericTest<T, LtEq<T>>(scalar),
            CompareOp.Gt => floating ? new NumericTest<T, GtOrNaN<T>>(scalar) : new NumericTest<T, Gt<T>>(scalar),
            _ => floating ? new NumericTest<T, GtEqOrNaN<T>>(scalar) : new NumericTest<T, GtEq<T>>(scalar),
        };
    }
}
