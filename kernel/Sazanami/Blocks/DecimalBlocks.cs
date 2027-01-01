using System.Numerics;
using System.Numerics.Tensors;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// Arithmetic and conversions of Decimal128 columns by blocks: exact, rounded half to even, the rows whose result has too
/// many digits named rather than thrown for. A block's numbers are bounded together (<see cref="ColumnBlock.Bound"/>):
/// where the bounds prove that no result has too many digits, a plain loop on 128 bits (or on their low 64) computes
/// them; else each row is computed by <see cref="DecimalMath"/>. Values are unscaled: whoever calls keeps the scales, and
/// says by how many places ("shift") an operand or a result moves.
/// </summary>
/// <remarks>
/// The rows that failed come as a mask over the scratch, or null when none did; they are among the valid ones, and hold
/// a number the result's type has (0 for a decimal): what is computed from it does not fail on its account. Null operands give null, and never fail.
/// </remarks>
internal static unsafe class DecimalBlocks
{
    /// <summary>|v| ≤ 2^126 is below 10^38: no decimal of 38 digits is exceeded, nor Int128 wrapped.</summary>
    private const int MaxBound = 126;

    /// <summary>Values within ±2^62: their sums hold in 64 bits.</summary>
    private const int LongBound = 62;

    /// <summary>The least b with 10^<paramref name="shift"/> ≤ 2^b.</summary>
    private static int ShiftBits(int shift) => shift == 0 ? 0 : 128 - (int)Int128.LeadingZeroCount(PowersOfTen.Int128s[shift]);

    /// <summary>The largest b with 2^b below 10^<paramref name="digits"/> (values within it need no check).</summary>
    private static int DigitBits(int digits) => 127 - (int)Int128.LeadingZeroCount(PowersOfTen.Int128s[digits]);

    /// <summary>The bound of a block's numbers, found when it is not known yet and kept in the block.</summary>
    private static int Bound(ref ColumnBlock block) => block.Bound != 0 ? block.Bound : Measure(ref block);

    private static int Measure(ref ColumnBlock block) => block.Bound = (byte)BoundOf(block.As<Int128>());

    /// <summary>The least b (from 1) with every |value| ≤ 2^b.</summary>
    internal static int BoundOf(ReadOnlySpan<Int128> values)
    {
        // The bits of ~v for a negative v: |v| is at most one more than they say, which 2^b still holds.
        ReadOnlySpan<long> words = MemoryMarshal.Cast<Int128, long>(values);
        ref long first = ref MemoryMarshal.GetReference(words);
        int i = 0;
        long low = 0, high = 0;
        if (Vector256.IsHardwareAccelerated && words.Length >= 4)
        {
            Vector256<long> bits = default;
            for (; i <= words.Length - 4; i += 4)
            {
                Vector256<long> v = Vector256.LoadUnsafe(ref first, (nuint)i);
                bits |= v ^ Vector256.LessThan(Vector256.Shuffle(v, Vector256.Create(1L, 1, 3, 3)), Vector256<long>.Zero);
            }
            (low, high) = (bits[0] | bits[2], bits[1] | bits[3]);
        }
        for (; i < words.Length; i += 2)
        {
            long sign = words[i + 1] >> 63;
            low |= words[i] ^ sign;
            high |= words[i + 1] ^ sign;
        }
        return Math.Max(1, high != 0 ? 128 - BitOperations.LeadingZeroCount((ulong)high) : 64 - BitOperations.LeadingZeroCount((ulong)low));
    }

    /// <summary>The operand flat or constant, and whether it has values at all.</summary>
    private static bool Load(ref ColumnBlock operand, BlockScratch scratch)
    {
        if (IsNull(operand)) return false;
        if (operand.Encoding == BlockEncoding.Dictionary) operand = BlockKernels.Flatten(operand, operand.Storage, scratch);
        return true;
    }

    private static bool IsNull(in ColumnBlock block) => block.Storage == StorageType.Null || block.Encoding == BlockEncoding.Constant && block.Valid != null && (*block.Valid & 1) == 0;

    private static ColumnBlock Result(in ColumnBlock a, in ColumnBlock b, int bound, BlockScratch scratch)
    {
        ColumnBlock result = ColumnBlock.Flat(StorageType.Int128, scratch.RentPointer<Int128>(a.Length), BlockKernels.ValidInBoth(a, b, scratch), a.Length);
        result.Bound = (byte)bound;
        return result;
    }

    // How far apart an operand's values are: a constant has one for every row.
    private static int Step(in ColumnBlock block) => block.Encoding == BlockEncoding.Constant ? 0 : 1;

    private static void Same(in ColumnBlock a, in ColumnBlock b)
    {
        if (a.Length != b.Length) throw new ArgumentException($"Blocks of {a.Length} and {b.Length} rows.");
    }

    /// <summary>
    /// <paramref name="a"/> × 10^<paramref name="shiftA"/> + <paramref name="b"/> × 10^<paramref name="shiftB"/> (the
    /// difference with <paramref name="subtract"/>), of at most 38 digits.
    /// </summary>
    public static ColumnBlock Add(ref ColumnBlock a, int shiftA, ref ColumnBlock b, int shiftB, bool subtract, BlockScratch scratch, out ulong* failed)
    {
        Same(a, b);
        failed = null;
        if (!Load(ref a, scratch) || !Load(ref b, scratch)) return ColumnBlock.Nulls(a.Length);
        int bits = Needed(Bound(ref a), Bound(ref b));
        // A bound derived from others may be far above the values: measured before every row is checked.
        if (bits > MaxBound) bits = Needed(Measure(ref a), Measure(ref b));
        ColumnBlock result = Result(a, b, bits <= MaxBound ? bits : 0, scratch);
        Int128* x = (Int128*)a.Values, y = (Int128*)b.Values, sum = (Int128*)result.Values;
        int stepA = Step(a), stepB = Step(b), length = a.Length;
        Int128 timesA = PowersOfTen.Int128s[shiftA], timesB = subtract ? -PowersOfTen.Int128s[shiftB] : PowersOfTen.Int128s[shiftB];
        if (bits <= LongBound) Longs(x, stepA, (long)timesA, y, stepB, (long)timesB, sum, length);
        else if (bits <= MaxBound)
        {
            for (int i = 0; i < length; i++, x += stepA, y += stepB) sum[i] = unchecked(*x * timesA + *y * timesB);
        }
        else
        {
            for (int i = 0; i < length; i++, x += stepA, y += stepB)
            {
                sum[i] = 0;
                if (IsValid(result.Valid, i) && !DecimalMath.TryAdd(*x, shiftA, subtract ? -*y : *y, shiftB, out sum[i])) Fail(ref failed, i, length, scratch);
            }
        }
        return result;

        int Needed(int boundA, int boundB) => Math.Max(boundA + ShiftBits(shiftA), boundB + ShiftBits(shiftB)) + 1;

        static void Longs(Int128* x, int stepA, long timesA, Int128* y, int stepB, long timesB, Int128* sum, int length)
        {
            for (int i = 0; i < length; i++, x += stepA, y += stepB) Store(sum + i, unchecked(*(long*)x * timesA + *(long*)y * timesB));
        }
    }

    // A 64-bit number as 128 bits.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Store(Int128* target, long value)
    {
        ((long*)target)[0] = value;
        ((long*)target)[1] = value >> 63;
    }

    /// <summary>
    /// <paramref name="a"/> × <paramref name="b"/> × 10^<paramref name="shift"/> (-38 to 38: the places of the result less
    /// those of both operands), rounded, of at most 38 digits.
    /// </summary>
    public static ColumnBlock Multiply(ref ColumnBlock a, ref ColumnBlock b, int shift, BlockScratch scratch, out ulong* failed)
    {
        Same(a, b);
        failed = null;
        if (!Load(ref a, scratch) || !Load(ref b, scratch)) return ColumnBlock.Nulls(a.Length);
        int up = Math.Max(shift, 0), bits = Bound(ref a) + Bound(ref b) + ShiftBits(up);
        if (bits > MaxBound) bits = Measure(ref a) + Measure(ref b) + ShiftBits(up);
        ColumnBlock result = Result(a, b, bits <= MaxBound ? bits : 0, scratch);
        Int128* x = (Int128*)a.Values, y = (Int128*)b.Values, product = (Int128*)result.Values;
        int stepA = Step(a), stepB = Step(b), length = a.Length;
        if (bits > MaxBound)
        {
            for (int i = 0; i < length; i++, x += stepA, y += stepB)
            {
                product[i] = 0;
                if (IsValid(result.Valid, i) && !DecimalMath.TryMultiply(*x, *y, shift, out product[i])) Fail(ref failed, i, length, scratch);
            }
            return result;
        }
        if (bits <= LongBound)
        {
            for (int i = 0; i < length; i++, x += stepA, y += stepB) Store(product + i, unchecked(*(long*)x * *(long*)y));
        }
        else if (a.Bound <= LongBound && b.Bound <= LongBound)
        {
            for (int i = 0; i < length; i++, x += stepA, y += stepB)
            {
                ((long*)(product + i))[1] = Math.BigMul(*(long*)x, *(long*)y, out long low);
                ((long*)(product + i))[0] = low;
            }
        }
        else
        {
            for (int i = 0; i < length; i++, x += stepA, y += stepB) product[i] = unchecked(*x * *y);
        }
        if (shift != 0) Shift(product, product, length, shift, ref result.Bound, bits);
        return result;
    }

    // values × 10^shift (which no value leaves 128 bits by), rounded, and the bound of the results.
    private static void Shift(Int128* values, Int128* target, int length, int shift, ref byte bound, int bits, bool awayFromZero = false)
    {
        if (shift > 0)
        {
            Int128 times = PowersOfTen.Int128s[shift];
            for (int i = 0; i < length; i++) target[i] = unchecked(values[i] * times);
            return;
        }
        Int128 divisor = PowersOfTen.Int128s[-shift];
        if (bits <= LongBound && -shift <= 18) Divide64(values, target, length, (ulong)divisor, awayFromZero);
        else if (awayFromZero) for (int i = 0; i < length; i++) target[i] = DecimalMath.DivideAwayFromZero(values[i], divisor);
        else for (int i = 0; i < length; i++) target[i] = DecimalMath.Divide(values[i], divisor);
        // 2^bits / 10^k is at most 2^(bits - DigitBits(k)); rounding to the nearest reaches a power of two, never passes it.
        bound = (byte)Math.Max(1, bits - DigitBits(-shift));
    }

    // values / divisor (below 2^63) of values within ±2^62, rounded to the nearest: by a product with 2^64 / divisor, which is at most one too few.
    private static void Divide64(Int128* values, Int128* target, int length, ulong divisor, bool awayFromZero)
    {
        ulong inverse = (ulong)((UInt128.One << 64) / divisor);
        for (int i = 0; i < length; i++)
        {
            long value = *(long*)(values + i), sign = value >> 63;
            ulong magnitude = (ulong)((value ^ sign) - sign), quotient = Math.BigMul(magnitude, inverse, out _), rest = magnitude - quotient * divisor;
            if (rest >= divisor)
            {
                quotient++;
                rest -= divisor;
            }
            ulong other = divisor - rest;
            if (rest > other || rest == other && (awayFromZero || (quotient & 1) != 0)) quotient++;
            long result = ((long)quotient ^ sign) - sign;
            ((long*)(target + i))[0] = result;
            ((long*)(target + i))[1] = result >> 63;
        }
    }

    /// <summary>
    /// <paramref name="a"/> × 10^<paramref name="shift"/> / <paramref name="b"/> (0 to 76: the places of the result and
    /// the divisor less the dividend's), rounded, of at most 38 digits; null where <paramref name="b"/> is 0.
    /// </summary>
    public static ColumnBlock Divide(ref ColumnBlock a, ref ColumnBlock b, int shift, BlockScratch scratch, out ulong* failed)
    {
        Same(a, b);
        failed = null;
        if (!Load(ref a, scratch) || !Load(ref b, scratch)) return ColumnBlock.Nulls(a.Length);
        int bits = int.MaxValue;
        if (shift <= DecimalMath.MaxDigits)
        {
            bits = Bound(ref a) + ShiftBits(shift);
            if (bits > MaxBound) bits = Measure(ref a) + ShiftBits(shift);
        }
        ColumnBlock result = Result(a, b, bits <= MaxBound ? bits : 0, scratch);
        Int128* x = (Int128*)a.Values, y = (Int128*)b.Values, quotient = (Int128*)result.Values;
        int stepA = Step(a), stepB = Step(b), length = a.Length;
        Int128 times = bits <= MaxBound ? PowersOfTen.Int128s[shift] : 0;
        ulong* zeros = null;
        for (int i = 0; i < length; i++, x += stepA, y += stepB)
        {
            Int128 divisor = *y;
            quotient[i] = 0;
            if (divisor == 0)
            {
                Set(ref zeros, i, length, scratch);
                continue;
            }
            if (bits <= MaxBound)
            {
                Int128 dividend = unchecked(*x * times);
                // The divisor above zero (-MinValue, which only a null row holds, stays negative: any quotient does).
                quotient[i] = divisor > 0 ? DecimalMath.Divide(dividend, divisor)
                    : divisor == Int128.MinValue ? 0
                    : DecimalMath.Divide(-dividend, -divisor);
            }
            else if (IsValid(result.Valid, i) && !DecimalMath.TryDivide(*x, divisor, shift, out quotient[i])) Fail(ref failed, i, length, scratch);
        }
        return zeros == null ? result : Without(result, zeros, scratch);
    }

    /// <summary>
    /// What is left of <paramref name="a"/> × 10^<paramref name="shiftA"/> divided by <paramref name="b"/> ×
    /// 10^<paramref name="shiftB"/> towards zero (the sign of the dividend, as .NET and SQL have it); null where
    /// <paramref name="b"/> is 0. One of the shifts is 0. No row fails: what is left is no further from zero than either
    /// operand. It comes × 10^<paramref name="scaled"/>, at which <paramref name="a"/> has no more than 38 digits either.
    /// </summary>
    public static ColumnBlock Remainder(ref ColumnBlock a, int shiftA, ref ColumnBlock b, int shiftB, int scaled, BlockScratch scratch)
    {
        Same(a, b);
        if (!Load(ref a, scratch) || !Load(ref b, scratch)) return ColumnBlock.Nulls(a.Length);
        int bitsA = Bound(ref a) + ShiftBits(shiftA), bitsB = Bound(ref b) + ShiftBits(shiftB);
        if (Math.Max(bitsA, bitsB) > MaxBound) (bitsA, bitsB) = (Measure(ref a) + ShiftBits(shiftA), Measure(ref b) + ShiftBits(shiftB));
        bool plain = Math.Max(bitsA, bitsB) <= MaxBound; // neither operand at its shift wraps
        int bits = Math.Min(bitsA, bitsB) + ShiftBits(scaled);
        ColumnBlock result = Result(a, b, bits <= MaxBound ? bits : 0, scratch);
        Int128* x = (Int128*)a.Values, y = (Int128*)b.Values, rest = (Int128*)result.Values;
        int stepA = Step(a), stepB = Step(b), length = a.Length;
        Int128 timesA = PowersOfTen.Int128s[shiftA], timesB = PowersOfTen.Int128s[shiftB], times = PowersOfTen.Int128s[scaled];
        ulong* zeros = null;
        for (int i = 0; i < length; i++, x += stepA, y += stepB)
        {
            rest[i] = 0;
            if (*y == 0) Set(ref zeros, i, length, scratch);
            else if (!plain)
            {
                if (IsValid(result.Valid, i)) rest[i] = unchecked(DecimalMath.Remainder(*x, shiftA, *y, shiftB) * times);
            }
            // A null row may hold any bits: the least number over -1 traps.
            else if (unchecked(*y * timesB) is var divisor && divisor != -1 && divisor != 0) rest[i] = unchecked(unchecked(*x * timesA) % divisor * times);
        }
        return zeros == null ? result : Without(result, zeros, scratch);
    }

    /// <summary>-<paramref name="a"/>.</summary>
    public static ColumnBlock Negate(ref ColumnBlock a, BlockScratch scratch)
    {
        if (!Load(ref a, scratch)) return ColumnBlock.Nulls(a.Length);
        ColumnBlock result = Like<Int128>(a, scratch);
        result.Bound = a.Bound;
        ReadOnlySpan<Int128> values = a.As<Int128>();
        var negated = (Int128*)result.Values;
        for (int i = 0; i < values.Length; i++) negated[i] = unchecked(-values[i]);
        return result;
    }

    /// <summary>|<paramref name="a"/>|.</summary>
    public static ColumnBlock Abs(ref ColumnBlock a, BlockScratch scratch)
    {
        if (!Load(ref a, scratch)) return ColumnBlock.Nulls(a.Length);
        ColumnBlock result = Like<Int128>(a, scratch);
        result.Bound = a.Bound;
        ReadOnlySpan<Int128> values = a.As<Int128>();
        var absolute = (Int128*)result.Values;
        for (int i = 0; i < values.Length; i++)
        {
            Int128 sign = values[i] >> 127;
            absolute[i] = unchecked((values[i] ^ sign) - sign);
        }
        return result;
    }

    /// <summary>A block of as many values as <paramref name="block"/> (flat or constant), valid where it is.</summary>
    private static ColumnBlock Like<T>(in ColumnBlock block, BlockScratch scratch) where T : unmanaged
    {
        ColumnBlock result = ColumnBlock.Flat(StorageTypes.Of<T>(), scratch.RentPointer<T>(Values(block)), block.Valid, block.Length);
        result.Encoding = block.Encoding;
        return result;
    }

    private static int Values(in ColumnBlock block) => block.Encoding == BlockEncoding.Constant ? 1 : block.Length;

    /// <summary>
    /// <paramref name="a"/> × 10^<paramref name="shift"/> (-38 to 38), rounded half to even, or
    /// <paramref name="awayFromZero"/>, of at most <paramref name="digits"/> digits.
    /// </summary>
    public static ColumnBlock Rescale(ref ColumnBlock a, int shift, int digits, BlockScratch scratch, out ulong* failed, bool awayFromZero = false)
    {
        failed = null;
        if (!Load(ref a, scratch)) return ColumnBlock.Nulls(a.Length);
        int most = DigitBits(digits), bits = Needed(Bound(ref a));
        if (bits > most) bits = Needed(Measure(ref a));
        if (shift == 0 && bits <= most) return a;
        ColumnBlock result = Like<Int128>(a, scratch);
        Int128* values = (Int128*)a.Values, target = (Int128*)result.Values;
        int count = Values(a);
        if (bits <= most)
        {
            result.Bound = (byte)bits;
            Shift(values, target, count, shift, ref result.Bound, shift < 0 ? a.Bound : bits, awayFromZero);
            return result;
        }
        for (int i = 0; i < count; i++)
        {
            target[i] = 0;
            if (IsValid(result.Valid, i) && !DecimalMath.TryRescale(values[i], shift, digits, out target[i], awayFromZero)) Fail(ref failed, i, count, scratch);
        }
        Spread(a, ref failed, scratch);
        return result;

        int Needed(int bound) => shift >= 0 ? bound + ShiftBits(shift) : Math.Max(1, bound - DigitBits(-shift));
    }

    /// <summary>
    /// <paramref name="a"/> without its last <paramref name="places"/> digits (0 to 38), which are 0 then: rounded to the nearest,
    /// halves to even or away from zero, or towards zero, down or up. Those of more than 38 digits failed.
    /// </summary>
    public static ColumnBlock Round(ref ColumnBlock a, int places, MidpointRounding mode, BlockScratch scratch, out ulong* failed)
    {
        failed = null;
        if (places == 0) return a;
        if (mode is MidpointRounding.ToEven or MidpointRounding.AwayFromZero)
        {
            ColumnBlock rounded = Rescale(ref a, -places, DecimalMath.MaxDigits, scratch, out _, mode == MidpointRounding.AwayFromZero);
            return Rescale(ref rounded, places, DecimalMath.MaxDigits, scratch, out failed);
        }
        if (!Load(ref a, scratch)) return ColumnBlock.Nulls(a.Length);
        ColumnBlock result = Like<Int128>(a, scratch);
        result.Bound = a.Bound;
        ReadOnlySpan<Int128> values = a.As<Int128>();
        var cut = (Int128*)result.Values;
        Int128 unit = PowersOfTen.Int128s[places];
        // (A long's remainder is far cheaper.)
        if (Bound(ref a) <= LongBound && places <= 18)
            for (int i = 0; i < values.Length; i++) cut[i] = values[i] - (long)values[i] % (long)unit;
        else
            for (int i = 0; i < values.Length; i++) cut[i] = values[i] - values[i] % unit;
        if (mode == MidpointRounding.ToZero) return result;
        // One more where something was cut off on the side it is rounded to: the whole of a number that lay between two.
        bool up = mode == MidpointRounding.ToPositiveInfinity;
        for (int i = 0; i < values.Length; i++)
        {
            if (up ? values[i] > cut[i] : values[i] < cut[i]) cut[i] += up ? unit : -unit;
            if (!DecimalMath.Fits(cut[i], DecimalMath.MaxDigits))
            {
                cut[i] = 0;
                if (IsValid(result.Valid, i)) Fail(ref failed, i, values.Length, scratch);
            }
        }
        result.Bound = 0; // (one may have carried past it)
        Spread(a, ref failed, scratch);
        return result;
    }

    /// <summary>
    /// <paramref name="a"/> × 10^<paramref name="shift"/> (0 to 38) for comparisons: ±10^38, beyond every decimal, where
    /// that has more than 38 digits.
    /// </summary>
    public static ColumnBlock Saturated(ref ColumnBlock a, int shift, BlockScratch scratch)
    {
        ColumnBlock result = Rescale(ref a, shift, DecimalMath.MaxDigits, scratch, out ulong* failed);
        if (failed == null) return result;
        Int128* values = (Int128*)a.Values, target = (Int128*)result.Values; // of its own: a row without a value is no shift by 0
        Int128 beyond = PowersOfTen.Int128s[DecimalMath.MaxDigits];
        for (int i = 0; i < Values(a); i++)
        {
            if (!IsValid(failed, i)) continue;
            target[i] = values[i] < 0 ? -beyond : beyond;
        }
        result.Bound = MaxBound + 1;
        return result;
    }

    /// <summary>Integers of any width as decimals without places (of at most 20 digits).</summary>
    public static ColumnBlock FromIntegers(in ColumnBlock integers, BlockScratch scratch)
    {
        ColumnBlock a = integers;
        if (!Load(ref a, scratch)) return ColumnBlock.Nulls(a.Length);
        return a.Storage switch
        {
            StorageType.Int8 => Widen<sbyte>(a, scratch, 7),
            StorageType.UInt8 => Widen<byte>(a, scratch, 8),
            StorageType.Int16 => Widen<short>(a, scratch, 15),
            StorageType.UInt16 => Widen<ushort>(a, scratch, 16),
            StorageType.Int32 => Widen<int>(a, scratch, 31),
            StorageType.UInt32 => Widen<uint>(a, scratch, 32),
            StorageType.Int64 => Widen<long>(a, scratch, 63),
            StorageType.UInt64 => Widen<ulong>(a, scratch, 64),
            var other => throw new ArgumentException($"{other} values are not integers."),
        };

        static ColumnBlock Widen<T>(in ColumnBlock a, BlockScratch scratch, byte bound) where T : unmanaged, IBinaryInteger<T>
        {
            ColumnBlock result = Like<Int128>(a, scratch);
            result.Bound = bound;
            ReadOnlySpan<T> values = a.As<T>();
            var target = (Int128*)result.Values;
            for (int i = 0; i < values.Length; i++) target[i] = Int128.CreateTruncating(values[i]);
            return result;
        }
    }

    /// <summary>The whole part (truncated toward zero) of decimals of <paramref name="scale"/> places as integers of type <typeparamref name="T"/>; those beyond its range failed.</summary>
    public static ColumnBlock ToIntegers<T>(ref ColumnBlock a, int scale, BlockScratch scratch, out ulong* failed) where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
    {
        failed = null;
        if (!Load(ref a, scratch)) return ColumnBlock.Nulls(a.Length);
        ColumnBlock result = Like<T>(a, scratch);
        Int128 divisor = PowersOfTen.Int128s[scale], least = Int128.CreateChecked(T.MinValue), most = Int128.CreateChecked(T.MaxValue);
        ReadOnlySpan<Int128> values = a.As<Int128>();
        var target = (T*)result.Values;
        bool isShort = Bound(ref a) <= LongBound && scale <= 18;
        for (int i = 0; i < values.Length; i++)
        {
            Int128 whole = scale == 0 ? values[i] : isShort ? (long)values[i] / (long)divisor : values[i] / divisor;
            target[i] = T.CreateTruncating(whole);
            if ((whole < least || whole > most) && IsValid(result.Valid, i)) Fail(ref failed, i, values.Length, scratch);
        }
        Spread(a, ref failed, scratch);
        return result;
    }

    /// <summary>Integers of another type; those beyond its range failed.</summary>
    public static ColumnBlock Integers<TFrom, TTo>(in ColumnBlock integers, BlockScratch scratch, out ulong* failed)
        where TFrom : unmanaged, IBinaryInteger<TFrom>
        where TTo : unmanaged, IBinaryInteger<TTo>, IMinMaxValue<TTo>
    {
        failed = null;
        ColumnBlock a = integers;
        if (!Load(ref a, scratch)) return ColumnBlock.Nulls(a.Length);
        ColumnBlock result = Like<TTo>(a, scratch);
        ReadOnlySpan<TFrom> values = a.As<TFrom>();
        if (values.IsEmpty) return result;
        TensorPrimitives.ConvertTruncating(values, new Span<TTo>(result.Values, values.Length));
        MinMax.Integers(values, out TFrom min, out TFrom max);
        if (Holds(min) && Holds(max)) return result;
        for (int i = 0; i < values.Length; i++)
        {
            if (!Holds(values[i]) && IsValid(result.Valid, i)) Fail(ref failed, i, values.Length, scratch);
        }
        Spread(a, ref failed, scratch);
        return result;

        // Saturated, a value within the range is itself.
        static bool Holds(TFrom value) => Int128.CreateTruncating(TTo.CreateSaturating(value)) == Int128.CreateTruncating(value);
    }

    /// <summary>The whole part (truncated toward zero) of floating values as integers; those beyond their range, and NaNs, failed.</summary>
    public static ColumnBlock WholeParts<TFrom, TTo>(in ColumnBlock numbers, BlockScratch scratch, out ulong* failed)
        where TFrom : unmanaged, IBinaryFloatingPointIeee754<TFrom>
        where TTo : unmanaged, IBinaryInteger<TTo>, IMinMaxValue<TTo>
    {
        failed = null;
        ColumnBlock a = numbers;
        if (!Load(ref a, scratch)) return ColumnBlock.Nulls(a.Length);
        ColumnBlock result = Like<TTo>(a, scratch);
        ReadOnlySpan<TFrom> values = a.As<TFrom>();
        if (values.IsEmpty) return result;
        TensorPrimitives.ConvertSaturating(values, new Span<TTo>(result.Values, values.Length));
        // Both are powers of two (or 0), which every floating type holds exactly; the greatest integer itself may not be.
        TFrom least = TFrom.CreateChecked(TTo.MinValue), beyond = TFrom.CreateChecked(TTo.MaxValue / (TTo.One + TTo.One) + TTo.One) * (TFrom.One + TFrom.One);
        // (A NaN among them is the least and the greatest.)
        if (Holds(TensorPrimitives.Min(values)) && Holds(TensorPrimitives.Max(values))) return result;
        for (int i = 0; i < values.Length; i++)
        {
            if (!Holds(values[i]) && IsValid(result.Valid, i)) Fail(ref failed, i, values.Length, scratch);
        }
        Spread(a, ref failed, scratch);
        return result;

        bool Holds(TFrom value) => TFrom.Truncate(value) is var whole && whole >= least && whole < beyond;
    }

    /// <summary>
    /// Floating values as decimals of <paramref name="scale"/> places: as .NET has them (<see cref="DecimalMath.TryOfDouble"/>), or
    /// rounded <paramref name="once"/>, half away from zero (<see cref="DecimalMath.TryRoundDouble"/>); NaNs and those of more than <paramref name="digits"/> digits failed.
    /// </summary>
    public static ColumnBlock FromFloating<T>(in ColumnBlock numbers, int digits, int scale, bool once, BlockScratch scratch, out ulong* failed) where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        failed = null;
        ColumnBlock a = numbers;
        if (!Load(ref a, scratch)) return ColumnBlock.Nulls(a.Length);
        ColumnBlock result = Like<Int128>(a, scratch);
        ReadOnlySpan<T> values = a.As<T>();
        var target = (Int128*)result.Values;
        for (int i = 0; i < values.Length; i++)
        {
            double value = double.CreateTruncating(values[i]); // a float's, exactly
            bool fits = once ? DecimalMath.TryRoundDouble(value, digits, scale, out target[i]) : DecimalMath.TryOfDouble(value, digits, scale, out target[i]);
            if (!fits && IsValid(result.Valid, i)) Fail(ref failed, i, values.Length, scratch);
        }
        Spread(a, ref failed, scratch);
        return result;
    }

    /// <summary>Decimals of <paramref name="scale"/> places as the nearest <typeparamref name="T"/> (float or double), rounded once.</summary>
    public static ColumnBlock ToFloating<T>(ref ColumnBlock a, int scale, BlockScratch scratch) where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        if (!Load(ref a, scratch)) return ColumnBlock.Nulls(a.Length);
        ColumnBlock result = Like<T>(a, scratch);
        ReadOnlySpan<Int128> values = a.As<Int128>();
        var target = (T*)result.Values;
        // A value and a power of ten that T both holds exactly: one division rounds once.
        if (Bound(ref a) <= (typeof(T) == typeof(double) ? 53 : 24) && scale <= (typeof(T) == typeof(double) ? 22 : 10))
        {
            T divisor = T.CreateChecked(PowersOfTen.Int128s[scale]);
            fixed (Int128* from = values)
                for (int i = 0; i < values.Length; i++) target[i] = T.CreateTruncating(*(long*)(from + i)) / divisor;
            return result;
        }
        Exact(values, scale, target);
        return result;

        static void Exact(ReadOnlySpan<Int128> values, int scale, T* target)
        {
            for (int i = 0; i < values.Length; i++)
            {
                if (typeof(T) == typeof(double))
                {
                    target[i] = FastDouble.TryOfDecimal(values[i], scale, out double value) ? T.CreateTruncating(value) : OfText(values[i], scale);
                }
                else
                {
                    target[i] = FastDouble.TryOfDecimal(values[i], scale, out float value) ? T.CreateTruncating(value) : OfText(values[i], scale);
                }
            }
        }

        // As text, whose parsing rounds once whatever the digits.
        [MethodImpl(MethodImplOptions.NoInlining), SkipLocalsInit] // only the bytes written are read
        static T OfText(Int128 value, int scale)
        {
            Span<byte> text = stackalloc byte[DecimalText.MaxFormatBytes];
            ReadOnlySpan<byte> digits = text[..DecimalText.Format(value, scale, false, text)];
            if (typeof(T) == typeof(double))
            {
                FastDouble.TryParse(digits, out double wide);
                return T.CreateTruncating(wide);
            }
            FastDouble.TryParse(digits, out float narrow);
            return T.CreateTruncating(narrow);
        }
    }

    /// <summary><paramref name="block"/> (flat, or constant with none or all of its rows named) with the rows of <paramref name="rows"/> null.</summary>
    public static ColumnBlock Without(ColumnBlock block, ulong* rows, BlockScratch scratch)
    {
        if (block.Encoding == BlockEncoding.Constant) return Masks.IsZero(new(rows, Masks.Words(block.Length))) ? block : ColumnBlock.Nulls(block.Length);
        int words = Masks.Words(block.Length);
        ulong* valid = scratch.RentPointer<ulong>(words);
        for (int w = 0; w < words; w++)
            valid[w] = (block.Valid != null ? block.Valid[w] : w == words - 1 ? Masks.LastWord(block.Length) : ulong.MaxValue) & ~rows[w];
        block.Valid = valid;
        return block;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsValid(ulong* valid, int row) => valid == null || (valid[row >> 6] >> (row & 63) & 1) != 0;

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void Fail(ref ulong* failed, int row, int length, BlockScratch scratch) => Set(ref failed, row, length, scratch);

    private static void Set(ref ulong* mask, int row, int length, BlockScratch scratch)
    {
        if (mask == null)
        {
            int words = Masks.Words(length);
            mask = scratch.RentPointer<ulong>(words);
            new Span<ulong>(mask, words).Clear();
        }
        mask[row >> 6] |= 1UL << (row & 63);
    }

    // A constant's one value failed: every row did.
    private static void Spread(in ColumnBlock block, ref ulong* failed, BlockScratch scratch)
    {
        if (failed == null || block.Encoding != BlockEncoding.Constant) return;
        failed = scratch.RentPointer<ulong>(Masks.Words(block.Length));
        Masks.Fill(new Span<ulong>(failed, Masks.Words(block.Length)), block.Length, true);
    }
}
