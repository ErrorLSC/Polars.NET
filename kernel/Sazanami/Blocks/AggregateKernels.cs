using System.Globalization;
using System.Numerics;
using System.Numerics.Tensors;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

/// <summary>How two values become one: the lesser or the greater, by one of the orders of floating values.</summary>
internal interface IExtremum
{
    static abstract T Pick<T>(T x, T y) where T : unmanaged, INumber<T>;

    static abstract T Pick<T>(ReadOnlySpan<T> values) where T : unmanaged, INumber<T>;

    /// <summary>The value any other is picked over.</summary>
    static abstract T Identity<T>(bool floating) where T : unmanaged, INumber<T>;
}

/// <summary>How many values there are, their mean, and the sum of the squares of their distances from it: enough for a variance, and to put two such together.</summary>
internal struct Deviation : IMoments<Deviation>
{
    public double Values;
    public double Mean;
    public double Squares;

    /// <summary>One more value (Welford).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(double value)
    {
        double count = Values + 1, apart = value - Mean, mean = Mean + apart / count;
        Squares += Math.Abs(apart * (value - mean)); // below 0 only where a distance is beyond a double
        (Values, Mean) = (count, mean);
    }

    /// <summary>Takes in other values (Chan, Golub and LeVeque).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(in Deviation other)
    {
        if (other.Values == 0) return;
        if (Values == 0)
        {
            this = other;
            return;
        }
        double count = Values + other.Values, apart = other.Mean - Mean;
        Squares += other.Squares + apart * apart * (Values * other.Values / count);
        Mean += apart * (other.Values / count);
        Values = count;
    }

    /// <summary>That of <paramref name="values"/>, one at least.</summary>
    public static Deviation Of(ReadOnlySpan<double> values)
    {
        // The mean by the distances from one of them: equal values have none.
        double first = values[0], mean = first + Distances(values, first).Sum / values.Length;
        var (sum, squares) = Distances(values, mean);
        if (double.IsFinite(mean) && double.IsFinite(squares))
        {
            // What the mean was rounded by is taken out again.
            return new() { Values = values.Length, Mean = mean + sum / values.Length, Squares = Math.Max(0, squares - sum * sum / values.Length) };
        }
        Deviation one = default;
        foreach (double value in values) one.Add(value);
        return one;
    }

    private static (double Sum, double Squares) Distances(ReadOnlySpan<double> values, double from)
    {
        ref double start = ref MemoryMarshal.GetReference(values);
        Vector256<double> origin = Vector256.Create(from), sum = default, sum2 = default, squares = default, squares2 = default;
        int i = 0;
        for (; i <= values.Length - 8; i += 8)
        {
            Vector256<double> a = Vector256.LoadUnsafe(ref start, (nuint)i) - origin, b = Vector256.LoadUnsafe(ref start, (nuint)i + 4) - origin;
            sum += a;
            sum2 += b;
            squares += a * a;
            squares2 += b * b;
        }
        double total = Vector256.Sum(sum + sum2), square = Vector256.Sum(squares + squares2);
        for (; i < values.Length; i++)
        {
            double apart = values[i] - from;
            total += apart;
            square += apart * apart;
        }
        return (total, square);
    }

    /// <summary>Their variance, or its <paramref name="root"/>, with <paramref name="ddof"/> values fewer than there are to divide by; false where none are left.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly bool Read(int ddof, bool root, out double value)
    {
        value = Squares / (Values - ddof);
        if (root) value = Math.Sqrt(value);
        return Values > ddof;
    }
}

/// <summary>
/// A median or a quantile: the value a <paramref name="fraction"/> (0 to 1) of the way through others in order, <paramref name="between"/> two of
/// them (a Double) or the first whose share of them reaches it. With <paramref name="apart"/> it is the median of the distances of the values from their median.
/// </summary>
internal sealed class QuantileRule(double fraction, bool between, bool apart = false)
{
    // The fraction as it is written, by the fewest digits that give the double: what the double itself holds of 0.07, times 100, is more than 7.
    private readonly decimal _share = decimal.Parse(fraction.ToString("R", CultureInfo.InvariantCulture), NumberStyles.Float, CultureInfo.InvariantCulture);

    public double Fraction => fraction;

    public bool Between => between;

    public bool Apart => apart;

    /// <summary>The place, counted from 0, it is at among <paramref name="count"/> values in order, and how far on the way to the next one it lies (0: at it; the next is not needed).</summary>
    public (int Place, double Part) At(int count) => between ? AggregateKernels.PlaceBetween(fraction, count) : (AggregateKernels.PlaceOf(_share, count), 0);

    /// <summary>What lies there between two of <paramref name="values"/>, one at least, in order (<see cref="AggregateKernels.Order"/>).</summary>
    public double Double<T>(ReadOnlySpan<T> values, int nans) where T : unmanaged, INumber<T> => apart ? AggregateKernels.MedianDistance(values, nans) : AggregateKernels.Between(values, nans, fraction);

    /// <summary>The one of <paramref name="values"/> it is, one at least, in order (<see cref="AggregateKernels.Order"/>).</summary>
    public T One<T>(ReadOnlySpan<T> values, int nans) where T : unmanaged, INumber<T> => AggregateKernels.Placed(values, nans, AggregateKernels.PlaceOf(_share, values.Length));
}

/// <summary>
/// The kernels of aggregation: numbers of a block added up, or their least and greatest picked, over all its rows or by
/// the group of each row. States are the caller's, one per group. Rows without a value are made harmless first
/// (<see cref="Values{TFrom, T}"/>), so the loops look at no validity.
/// </summary>
internal static unsafe class AggregateKernels
{
    /// <summary>The columns <see cref="Add"/> adds side by side.</summary>
    private const int Lanes = 4;

    /// <summary>
    /// The values of a block of <typeparamref name="TFrom"/> as <typeparamref name="T"/> (integers wrap), null rows as
    /// <paramref name="missing"/>: its own memory where nothing changes.
    /// </summary>
    public static T* Values<TFrom, T>(in ColumnBlock block, T missing, BlockScratch scratch)
        where TFrom : unmanaged, INumber<TFrom>
        where T : unmanaged, INumber<T>
    {
        int length = block.Length;
        if (block.Storage == StorageType.Null)
        {
            T* none = scratch.RentPointer<T>(length);
            new Span<T>(none, length).Fill(missing);
            return none;
        }
        ColumnBlock flat = BlockKernels.Flatten(block, StorageTypes.Of<TFrom>(), scratch);
        if (typeof(TFrom) == typeof(T) && flat.Valid == null) return (T*)flat.Values;
        T* target = scratch.RentPointer<T>(length);
        if (typeof(TFrom) == typeof(T) && sizeof(T) == 16)
        {
            Int128 none = Unsafe.As<T, Int128>(ref missing);
            BlockKernels.Pick(new(flat.Valid, Masks.Words(length)), (Int128*)flat.Values, &none, 0, (Int128*)target, length);
            return target;
        }
        if (typeof(TFrom) == typeof(T) && sizeof(T) == 8)
        {
            ulong none = Unsafe.As<T, ulong>(ref missing);
            BlockKernels.Pick(new(flat.Valid, Masks.Words(length)), (ulong*)flat.Values, &none, 0, (ulong*)target, length);
            return target;
        }
        if (typeof(TFrom) == typeof(T)) flat.As<T>().CopyTo(new Span<T>(target, length));
        else TensorPrimitives.ConvertTruncating(flat.As<TFrom>(), new Span<T>(target, length));
        if (flat.Valid == null) return target;
        for (int row = 0; row < length; row++) target[row] = (flat.Valid[row >> 6] >> (row & 63) & 1) != 0 ? target[row] : missing;
        return target;
    }

    /// <summary>The booleans of a block as 0 and 1, null rows as 0.</summary>
    public static long* Booleans(in ColumnBlock block, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(block, StorageType.Bit, scratch);
        long* target = scratch.RentPointer<long>(block.Length);
        ReadOnlySpan<ulong> bits = flat.Bits;
        for (int row = 0; row < block.Length; row++)
        {
            ulong word = flat.Valid == null ? bits[row >> 6] : bits[row >> 6] & flat.Valid[row >> 6];
            target[row] = (long)(word >> (row & 63) & 1);
        }
        return target;
    }

    /// <summary>The sum of all values. Of <see cref="Int128"/>s <paramref name="bound"/> is <see cref="ColumnBlock.Bound"/>, 0 when not known.</summary>
    public static T Sum<T>(T* values, int rows, int bound = 0) where T : unmanaged, INumber<T>
    {
        if (typeof(T) != typeof(Int128)) return TensorPrimitives.Sum(new ReadOnlySpan<T>(values, rows));
        if (bound == 0 || bound + BitOperations.Log2((uint)rows | 1) + 1 > 62) return (T)(object)Sum((Int128*)values, null, rows);
        // Few enough bits for the low halves alone, and for their sum.
        long* halves = (long*)values;
        long a = 0, b = 0, c = 0, d = 0;
        int row = 0;
        for (; row + 4 <= rows; row += 4)
        {
            a += halves[2 * row];
            b += halves[2 * row + 2];
            c += halves[2 * row + 4];
            d += halves[2 * row + 6];
        }
        for (; row < rows; row++) a += halves[2 * row];
        return (T)(object)(Int128)(a + b + c + d);
    }

    /// <summary>The sum of the values whose bit is set in <paramref name="valid"/> (null: of all), modulo 2^128.</summary>
    /// <remarks>
    /// Each value as four numbers of 32 bits, added up in lanes of 64, which 2^32 of them do not fill: no carry goes from one half to the other until the end.
    /// </remarks>
    public static Int128 Sum(Int128* values, ulong* valid, int rows)
    {
        Vector256<ulong> low = Vector256.Create(0xFFFF_FFFFUL), lows = default, highs = default;
        int row = 0;
        fixed (ulong* masks = BlockKernels.PairMasks)
        {
            for (; row + 2 <= rows; row += 2)
            {
                Vector256<ulong> pair = Vector256.Load((ulong*)(values + row));
                // (A mask looked up, not a branch on it: nulls come in no pattern.)
                if (valid != null) pair &= Vector256.Load(masks + 4 * (valid[row >> 6] >> (row & 63) & 3));
                lows += pair & low;
                highs += Vector256.ShiftRightLogical(pair, 32);
            }
        }
        // The low and the high halves of both values of a pair.
        UInt128 sum = (UInt128)lows[0] + lows[2] + ((UInt128)highs[0] + highs[2] << 32) + ((UInt128)lows[1] + lows[3] << 64) + ((UInt128)highs[1] + highs[3] << 96);
        if (row < rows && (valid == null || (valid[row >> 6] >> (row & 63) & 1) != 0)) sum += (UInt128)values[row];
        return (Int128)sum;
    }

    /// <summary>The sum in 128 bits of the values, of at most <paramref name="digits"/> (18) digits each, whose bit is set in <paramref name="valid"/> (null: of all).</summary>
    public static Int128 Sum(long* values, ulong* valid, int rows, int digits)
    {
        int row = 0;
        Int128 sum;
        if (digits + DecimalMath.Digits(rows) <= 18)
        {
            // No sum of so many leaves 64 bits.
            Vector256<long> sums = default;
            fixed (ulong* masks = BlockKernels.QuadMasks)
            {
                if (valid == null) for (; row + 4 <= rows; row += 4) sums += Vector256.Load(values + row);
                else for (; row + 4 <= rows; row += 4) sums += Vector256.Load(values + row) & Vector256.Load((long*)masks + 4 * (valid[row >> 6] >> (row & 63) & 15));
            }
            sum = Vector256.Sum(sums);
        }
        else
        {
            // Each value moved up by 2^63, to be none below 0, as two numbers of 32 bits: lanes of 64 hold the sums of 2^32 of those.
            Vector256<ulong> low = Vector256.Create(0xFFFF_FFFFUL), sign = Vector256.Create(1UL << 63), lows = default, highs = default;
            fixed (ulong* masks = BlockKernels.QuadMasks)
            {
                for (; row + 4 <= rows; row += 4)
                {
                    Vector256<ulong> four = Vector256.Load((ulong*)values + row);
                    if (valid != null) four &= Vector256.Load(masks + 4 * (valid[row >> 6] >> (row & 63) & 15));
                    four ^= sign;
                    lows += four & low;
                    highs += Vector256.ShiftRightLogical(four, 32);
                }
            }
            sum = (Int128)Vector256.Sum(lows) + ((Int128)Vector256.Sum(highs) << 32) - ((Int128)row << 63);
        }
        for (; row < rows; row++) sum += valid == null || (valid[row >> 6] >> (row & 63) & 1) != 0 ? values[row] : 0;
        return sum;
    }

    /// <summary>
    /// Adds <paramref name="count"/> columns to the states of the groups of their rows: column <c>c</c> of row <c>i</c>
    /// to <c>states[groups[i] * count + c]</c>. Up to <see cref="Lanes"/> columns go in one pass: rows after another of
    /// one group wait for each other's sum, those columns do not.
    /// </summary>
    public static void Add<T>(T** columns, int count, int* groups, int rows, T* states) where T : unmanaged, IAdditionOperators<T, T, T> => Add<T, T>(columns, count, groups, rows, states);

    /// <summary>The same of values of 64 bits added up in 128.</summary>
    public static void Add(long** columns, int count, int* groups, int rows, Int128* states) => Add<long, Int128>(columns, count, groups, rows, states);

    /// <summary>A value as the type it is added up in: its own, or 128 bits for 64.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static T As<TValue, T>(TValue value) where TValue : unmanaged where T : unmanaged
    {
        if (typeof(TValue) == typeof(T)) return Unsafe.As<TValue, T>(ref value);
        Int128 wide = Unsafe.As<TValue, long>(ref value);
        return Unsafe.As<Int128, T>(ref wide);
    }

    private static void Add<TValue, T>(TValue** columns, int count, int* groups, int rows, T* states) where TValue : unmanaged where T : unmanaged, IAdditionOperators<T, T, T>
    {
        for (int first = 0; first < count; first += Lanes)
        {
            T* state = states + first;
            TValue* a = columns[first];
            switch (count - first)
            {
                case 1:
                    for (int i = 0; i < rows; i++) state[(long)groups[i] * count] += As<TValue, T>(a[i]);
                    break;
                case 2:
                {
                    TValue* b = columns[first + 1];
                    for (int i = 0; i < rows; i++)
                    {
                        T* s = state + (long)groups[i] * count;
                        s[0] += As<TValue, T>(a[i]);
                        s[1] += As<TValue, T>(b[i]);
                    }
                    break;
                }
                case 3:
                {
                    TValue* b = columns[first + 1], c = columns[first + 2];
                    for (int i = 0; i < rows; i++)
                    {
                        T* s = state + (long)groups[i] * count;
                        s[0] += As<TValue, T>(a[i]);
                        s[1] += As<TValue, T>(b[i]);
                        s[2] += As<TValue, T>(c[i]);
                    }
                    break;
                }
                default:
                {
                    TValue* b = columns[first + 1], c = columns[first + 2], d = columns[first + 3];
                    for (int i = 0; i < rows; i++)
                    {
                        T* s = state + (long)groups[i] * count;
                        s[0] += As<TValue, T>(a[i]);
                        s[1] += As<TValue, T>(b[i]);
                        s[2] += As<TValue, T>(c[i]);
                        s[3] += As<TValue, T>(d[i]);
                    }
                    break;
                }
            }
        }
    }

    /// <summary>Takes the values of the rows <paramref name="valid"/> has (null: all) into the state of their group, <c>states[groups[i] * stride]</c>, or, without groups, into the one state.</summary>
    public static void Deviate(double* values, ulong* valid, int* groups, int rows, Deviation* states, int stride, BlockScratch scratch)
    {
        if (groups != null)
        {
            if (valid == null) for (int i = 0; i < rows; i++) states[(long)groups[i] * stride].Add(values[i]);
            else for (int i = 0; i < rows; i++)
            {
                if ((valid[i >> 6] >> (i & 63) & 1) != 0) states[(long)groups[i] * stride].Add(values[i]);
            }
            return;
        }
        if (valid != null)
        {
            double* there = scratch.RentPointer<double>(rows);
            int count = 0;
            for (int i = 0; i < rows; i++)
            {
                there[count] = values[i];
                count += (int)(valid[i >> 6] >> (i & 63) & 1);
            }
            values = there;
            rows = count;
        }
        if (rows > 0) states->Merge(Deviation.Of(new(values, rows)));
    }

    /// <summary>Takes the pairs of the rows <paramref name="valid"/> has (null: all) into the state of their group, <c>states[groups[i] * stride]</c>, or, without groups, into the one state.</summary>
    public static void Relate(double* y, double* x, ulong* valid, int* groups, int rows, Regression* states, int stride)
    {
        if (groups == null)
        {
            Regression one = default;
            for (int i = 0; i < rows; i++)
            {
                if (valid == null || (valid[i >> 6] >> (i & 63) & 1) != 0) one.Add(y[i], x[i]);
            }
            states->Merge(one);
            return;
        }
        for (int i = 0; i < rows; i++)
        {
            if (valid == null || (valid[i >> 6] >> (i & 63) & 1) != 0) states[(long)groups[i] * stride].Add(y[i], x[i]);
        }
    }

    /// <summary>The same of numbers: those of the rows <paramref name="valid"/> has (null: all) into the state of their group, or, without groups, into the one state.</summary>
    public static void Take<TState>(double* values, ulong* valid, int* groups, int rows, TState* states, int stride) where TState : unmanaged, INumberState<TState>
    {
        if (groups == null)
        {
            TState one = default;
            for (int i = 0; i < rows; i++)
            {
                if (valid == null || (valid[i >> 6] >> (i & 63) & 1) != 0) one.Add(values[i]);
            }
            states->Merge(one);
            return;
        }
        for (int i = 0; i < rows; i++)
        {
            if (valid == null || (valid[i >> 6] >> (i & 63) & 1) != 0) states[(long)groups[i] * stride].Add(values[i]);
        }
    }

    /// <summary>
    /// Puts the values of a group in order for a median or a quantile to be picked from: the NaN first, as many as are returned (they
    /// count as the largest: <see cref="Placed"/>), then the numbers ascending, -0 before 0.
    /// </summary>
    public static int Order<T>(Span<T> values, bool floating) where T : unmanaged, INumber<T>
    {
        values.Sort(); // NaN before all numbers
        if (!floating) return 0;
        int nans = 0;
        while (nans < values.Length && T.IsNaN(values[nans])) nans++;
        // The two zeros compare equal, and a sort leaves them as it finds them.
        Span<T> numbers = values[nans..];
        int first = 0, high = numbers.Length;
        while (first < high)
        {
            int middle = (int)(((uint)first + (uint)high) >> 1);
            if (numbers[middle] < T.Zero) first = middle + 1;
            else high = middle;
        }
        int end = first, negative = 0;
        for (; end < numbers.Length && numbers[end] == T.Zero; end++) negative += T.IsNegative(numbers[end]) ? 1 : 0;
        if (negative != 0 && negative != end - first)
        {
            numbers.Slice(first, negative).Fill(-T.Zero);
            numbers[(first + negative)..end].Fill(T.Zero);
        }
        return nans;
    }

    /// <summary>The value at a place, counted from 0, among values in order (<see cref="Order"/>), the <paramref name="nans"/> NaN at their start being the largest.</summary>
    public static T Placed<T>(ReadOnlySpan<T> values, int nans, int place) where T : unmanaged, INumber<T> =>
        place < values.Length - nans ? values[nans + place] : values[0];

    /// <summary>
    /// The place, counted from 0, of the first of <paramref name="count"/> values (one at least) whose share of them reaches
    /// <paramref name="share"/>, a fraction from 0 to 1 as it is written: exact, where a double's 0.07 times 100 is more than 7.
    /// </summary>
    public static int PlaceOf(decimal share, int count) => (int)Math.Clamp(decimal.Ceiling(share * count) - 1, 0, count - 1);

    /// <summary>
    /// What lies a <paramref name="fraction"/> (0 to 1) of the way from the first to the last of values in order (<see cref="Order"/>;
    /// one at least): the value at the place that is of the places between them, or between it and the next by what is left of the
    /// place. Between two equal values that value itself, an infinite one too.
    /// </summary>
    public static double Between<T>(ReadOnlySpan<T> values, int nans, double fraction) where T : unmanaged, INumber<T>
    {
        var (place, part) = PlaceBetween(fraction, values.Length);
        T at = Placed(values, nans, place);
        return Between(at, part > 0 ? Placed(values, nans, place + 1) : at, part);
    }

    /// <summary>The place at or before the one a <paramref name="fraction"/> of the way through <paramref name="count"/> values, and what is left to it: above 0 only where a next one is.</summary>
    public static (int Place, double Part) PlaceBetween(double fraction, int count)
    {
        double place = fraction * (count - 1);
        int low = Math.Min(count - 1, (int)Math.Floor(place));
        return (low, low + 1 < count ? place - low : 0);
    }

    /// <summary>What lies <paramref name="part"/> (0 to 1) of the way from a value to the next one; between equal ones that value itself.</summary>
    public static double Between<T>(T at, T next, double part) where T : unmanaged, INumber<T>
    {
        double least = double.CreateSaturating(at);
        if (part > 0)
        {
            double more = double.CreateSaturating(next);
            if (least != more) least = least * (1 - part) + more * part;
        }
        return least;
    }

    /// <summary>
    /// The median of the distances of <paramref name="values"/>, one at least, in order (<see cref="Order"/>), from their median: these go up on both sides of it, and the less of the two next ones is taken until it is reached.
    /// A distance that is NaN (of a NaN, or of an infinity from an infinite median) is the largest.
    /// </summary>
    public static double MedianDistance<T>(ReadOnlySpan<T> values, int nans) where T : unmanaged, INumber<T>
    {
        double median = Between(values, nans, 0.5), at = double.NaN, last = double.NaN;
        if (double.IsNaN(median)) return double.NaN;
        ReadOnlySpan<T> numbers = values[nans..];
        int above = 0, end = numbers.Length;
        while (above < end)
        {
            int middle = (above + end) >>> 1;
            if (double.CreateSaturating(numbers[middle]) < median) above = middle + 1;
            else end = middle;
        }
        var (place, part) = PlaceBetween(0.5, values.Length);
        for (int k = 0, below = above - 1; k <= place + (part > 0 ? 1 : 0); k++)
        {
            at = last;
            double left = below >= 0 ? median - double.CreateSaturating(numbers[below]) : double.NaN, right = above < numbers.Length ? double.CreateSaturating(numbers[above]) - median : double.NaN;
            bool isRight = right <= left || double.IsNaN(left);
            last = isRight ? right : left;
            if (isRight) above++;
            else below--;
        }
        return part > 0 ? Between(at, last, part) : last;
    }

    /// <summary>Adds one to the count of each row's group.</summary>
    public static void Count<T>(int* groups, int rows, T* counts) where T : unmanaged, IBinaryInteger<T>
    {
        for (int i = 0; i < rows; i++) counts[groups[i]]++;
    }

    /// <summary>Adds one to the count of the group of each row of <paramref name="block"/> that is null; <paramref name="groups"/> null: all rows are of the first.</summary>
    public static void CountNulls<T>(in ColumnBlock block, int* groups, T* counts, BlockScratch scratch) where T : unmanaged, IBinaryInteger<T>
    {
        int length = block.Length;
        if (block.AllValid && block.Encoding != BlockEncoding.Dictionary) return;
        Span<ulong> valid = scratch.RentMask(length);
        if (block.LoadValid(valid)) return;
        if (groups == null)
        {
            *counts += T.CreateTruncating(length - Masks.Count(valid));
            return;
        }
        for (int w = 0; w < valid.Length; w++)
        {
            ulong nulls = ~valid[w] & (w == valid.Length - 1 ? Masks.LastWord(length) : ulong.MaxValue);
            for (; nulls != 0; nulls &= nulls - 1) counts[groups[(w << 6) + BitOperations.TrailingZeroCount(nulls)]]++;
        }
    }

    /// <summary>
    /// Adds a column of 128-bit values to every <paramref name="stride"/>-th state as <see cref="Add"/> does, for sums
    /// that may leave 128 bits: <paramref name="carries"/> (as the states) counts how often each did, up less down.
    /// <paramref name="groups"/> null: all rows are of the first group.
    /// </summary>
    public static void AddCarrying(Int128* values, int* groups, int rows, Int128* states, long* carries, int stride)
    {
        for (int i = 0; i < rows; i++)
        {
            long at = groups == null ? 0 : (long)groups[i] * stride;
            AddCarrying(ref states[at], ref carries[at], values[i]);
        }
    }

    /// <summary>One value added to a sum of 128 bits and its carries.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void AddCarrying(ref Int128 state, ref long carries, Int128 value)
    {
        Int128 sum = unchecked(state + value);
        // Out of range when both have the sign the sum does not have.
        if (((state ^ sum) & (value ^ sum)) < 0) carries += value < 0 ? -1 : 1;
        state = sum;
    }

    /// <summary>Picks among the state of each row's group and its value.</summary>
    public static void Pick<T, TPick>(T* values, int* groups, int rows, T* states) where T : unmanaged, INumber<T> where TPick : struct, IExtremum
    {
        for (int i = 0; i < rows; i++)
        {
            ref T state = ref states[groups[i]];
            state = TPick.Pick(state, values[i]);
        }
    }

    // Four picks side by side, over the first value in each: for what the same value may be picked over twice. TensorPrimitives.MinNumber and MaxNumber are not for this: they give NaN where any value is.
    private static T Fold<T, TPick>(ReadOnlySpan<T> values) where T : unmanaged, INumber<T> where TPick : struct, IExtremum
    {
        T a = values[0], b = a, c = a, d = a;
        int i = 1;
        for (; i + 4 <= values.Length; i += 4)
        {
            a = TPick.Pick(a, values[i]);
            b = TPick.Pick(b, values[i + 1]);
            c = TPick.Pick(c, values[i + 2]);
            d = TPick.Pick(d, values[i + 3]);
        }
        for (; i < values.Length; i++) a = TPick.Pick(a, values[i]);
        return TPick.Pick(TPick.Pick(a, b), TPick.Pick(c, d));
    }

    private static T Lowest<T>(bool floating) where T : unmanaged, INumber<T> => floating ? T.CreateSaturating(double.NegativeInfinity) : T.CreateSaturating(Int128.MinValue);

    private static T Highest<T>(bool floating) where T : unmanaged, INumber<T> => floating ? T.CreateSaturating(double.PositiveInfinity) : T.CreateSaturating(Int128.MaxValue);

    private static T NaN<T>() where T : unmanaged, INumber<T> => T.CreateSaturating(double.NaN);

    /// <summary>The least value, NaN below every number.</summary>
    public readonly struct Least : IExtremum
    {
        public static T Pick<T>(T x, T y) where T : unmanaged, INumber<T> => T.Min(x, y);
        public static T Pick<T>(ReadOnlySpan<T> values) where T : unmanaged, INumber<T> => TensorPrimitives.Min(values);
        public static T Identity<T>(bool floating) where T : unmanaged, INumber<T> => Highest<T>(floating);
    }

    /// <summary>The greatest value, NaN below every number.</summary>
    public readonly struct Greatest : IExtremum
    {
        public static T Pick<T>(T x, T y) where T : unmanaged, INumber<T> => T.MaxNumber(x, y);
        public static T Pick<T>(ReadOnlySpan<T> values) where T : unmanaged, INumber<T> => Fold<T, Greatest>(values);
        public static T Identity<T>(bool floating) where T : unmanaged, INumber<T> => floating ? NaN<T>() : Lowest<T>(false);
    }

    /// <summary>The least value, NaN above every number.</summary>
    public readonly struct LeastNanLargest : IExtremum
    {
        public static T Pick<T>(T x, T y) where T : unmanaged, INumber<T> => T.MinNumber(x, y);
        public static T Pick<T>(ReadOnlySpan<T> values) where T : unmanaged, INumber<T> => Fold<T, LeastNanLargest>(values);
        public static T Identity<T>(bool floating) where T : unmanaged, INumber<T> => floating ? NaN<T>() : Highest<T>(false);
    }

    /// <summary>The greatest value, NaN above every number.</summary>
    public readonly struct GreatestNanLargest : IExtremum
    {
        public static T Pick<T>(T x, T y) where T : unmanaged, INumber<T> => T.Max(x, y);
        public static T Pick<T>(ReadOnlySpan<T> values) where T : unmanaged, INumber<T> => TensorPrimitives.Max(values);
        public static T Identity<T>(bool floating) where T : unmanaged, INumber<T> => Lowest<T>(floating);
    }

    /// <summary>The bits that every integer has. (No extremum, but put together the same way: two at a time, in any order, over a value that changes none.)</summary>
    public readonly struct BitsOfAll : IExtremum
    {
        public static T Pick<T>(T x, T y) where T : unmanaged, INumber<T> => FromBits<T>(ToBits(x) & ToBits(y));
        public static T Pick<T>(ReadOnlySpan<T> values) where T : unmanaged, INumber<T> => Fold<T, BitsOfAll>(values);
        public static T Identity<T>(bool floating) where T : unmanaged, INumber<T> => FromBits<T>(ulong.MaxValue);
    }

    /// <summary>The bits that any integer has.</summary>
    public readonly struct BitsOfAny : IExtremum
    {
        public static T Pick<T>(T x, T y) where T : unmanaged, INumber<T> => FromBits<T>(ToBits(x) | ToBits(y));
        public static T Pick<T>(ReadOnlySpan<T> values) where T : unmanaged, INumber<T> => Fold<T, BitsOfAny>(values);
        public static T Identity<T>(bool floating) where T : unmanaged, INumber<T> => T.Zero;
    }

    /// <summary>The bits that an odd number of integers has.</summary>
    public readonly struct BitsOfOdd : IExtremum
    {
        public static T Pick<T>(T x, T y) where T : unmanaged, INumber<T> => FromBits<T>(ToBits(x) ^ ToBits(y));

        public static T Pick<T>(ReadOnlySpan<T> values) where T : unmanaged, INumber<T>
        {
            T all = T.Zero;
            foreach (T value in values) all = Pick(all, value);
            return all;
        }

        public static T Identity<T>(bool floating) where T : unmanaged, INumber<T> => T.Zero;
    }

    // (The bits of a value of up to 64, whatever its type; what lies above them is lost again.)
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong ToBits<T>(T value) where T : unmanaged, INumber<T> => sizeof(T) switch
    {
        1 => *(byte*)&value,
        2 => *(ushort*)&value,
        4 => *(uint*)&value,
        _ => *(ulong*)&value,
    };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static T FromBits<T>(ulong bits) where T : unmanaged, INumber<T> => *(T*)&bits;
}
