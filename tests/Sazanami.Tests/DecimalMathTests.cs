using System.Numerics;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Sazanami.Tests;

/// <summary><see cref="DecimalMath"/>, the 256-bit arithmetic under it and <see cref="DecimalBlocks"/> against BigInteger.</summary>
public unsafe class DecimalMathTests
{
    private static readonly BigInteger s_limit = BigInteger.Pow(10, 38);

    private static BigInteger Pow(int exponent) => BigInteger.Pow(10, exponent);

    /// <summary>numerator / denominator rounded half to even.</summary>
    private static BigInteger Rounded(BigInteger numerator, BigInteger denominator)
    {
        if (denominator.Sign < 0) (numerator, denominator) = (-numerator, -denominator);
        BigInteger floor = BigInteger.DivRem(numerator, denominator, out BigInteger rest);
        if (rest.Sign < 0) (floor, rest) = (floor - 1, rest + denominator);
        int compared = (2 * rest).CompareTo(denominator);
        return compared > 0 || compared == 0 && !floor.IsEven ? floor + 1 : floor;
    }

    private static BigInteger Shifted(BigInteger value, int shift) => shift >= 0 ? value * Pow(shift) : Rounded(value, Pow(-shift));

    private static BigInteger Of(in Int256Bits v) => (BigInteger)v.P3 << 192 | (BigInteger)v.P2 << 128 | (BigInteger)v.P1 << 64 | v.P0;

    /// <summary>A finite double of any size, those a decimal holds the most; many with a half at some place.</summary>
    private static double AnyDouble(Random random) => random.Next(6) switch
    {
        0 => BitConverter.Int64BitsToDouble(random.NextInt64()) is var any && double.IsFinite(any) ? any : 0.5,
        1 => (random.NextInt64(1L << 53) + 0.5) * Math.ScaleB(1, -random.Next(60)),
        2 => random.Next(-1000, 1000) / 8.0,
        3 => random.NextInt64(1L << 40) / Math.Pow(10, random.Next(20)),
        4 => Math.ScaleB(1, random.Next(-80, 97)) * (random.Next(3) == 0 ? 1 : 1 - Math.ScaleB(1, -53)),
        _ => (random.NextDouble() - 0.5) * Math.Pow(10, random.Next(-22, 31)),
    };

    // |value| × 10^scale = numerator / denominator.
    private static (BigInteger Numerator, BigInteger Denominator) Scaled(double value, int scale)
    {
        long bits = BitConverter.DoubleToInt64Bits(Math.Abs(value));
        int biased = (int)(bits >> 52);
        BigInteger mantissa = biased == 0 ? bits : bits & (1L << 52) - 1 | 1L << 52;
        int exponent = Math.Max(biased, 1) - 1075;
        return exponent >= 0 ? ((mantissa << exponent) * Pow(scale), 1) : (mantissa * Pow(scale), BigInteger.One << -exponent);
    }

    [Fact]
    public void ADoubleAsADecimal_IsNets_AtEveryScale()
    {
        // (The tests run on .NET 11, whose conversion this is.)
        Random random = new(29);
        for (int round = 0; round < 1_000_000; round++)
        {
            double value = AnyDouble(random);
            int scale = random.Next(4) == 0 ? random.Next(29) : 18, digits = random.Next(3) == 0 ? random.Next(Math.Max(scale, 1), 39) : 38;
            BigInteger? expected = null;
            if (Math.Abs(value) < Math.ScaleB(1, 96))
            {
                decimal rounded = Math.Round((decimal)value, scale);
                expected = (BigInteger)new Int128((ulong)(uint)decimal.GetBits(rounded)[2], (ulong)(uint)decimal.GetBits(rounded)[1] << 32 | (uint)decimal.GetBits(rounded)[0]) * Pow(scale - rounded.Scale) * (rounded < 0 ? -1 : 1);
                if (BigInteger.Abs(expected.Value) >= Pow(digits)) expected = null;
            }
            bool fits = DecimalMath.TryOfDouble(value, digits, scale, out Int128 result);
            if (fits != expected.HasValue || (BigInteger)result != (expected ?? 0)) Assert.Fail($"{value:R} at {scale} places of {digits} digits: {(fits ? result : "none")}, not {expected?.ToString() ?? "none"}");
        }
        foreach (double none in (double[])[double.NaN, double.PositiveInfinity, double.NegativeInfinity, Math.ScaleB(1, 96)]) Assert.False(DecimalMath.TryOfDouble(none, 38, 0, out _));
        // Rounded where System.Decimal ends, and there again: one rounding gives ..645.
        Assert.True(DecimalMath.TryOfDouble(945001529.969741, 38, 18, out Int128 twice));
        Assert.Equal(Int128.Parse("945001529969740986824035644"), twice);
    }

    [Fact]
    public void ADoubleRoundedToADecimal_IsItsExactValueRoundedOnce()
    {
        Random random = new(31);
        for (int round = 0; round < 1_000_000; round++)
        {
            double value = AnyDouble(random);
            int scale = random.Next(39), digits = random.Next(Math.Max(scale, 1), 39);
            (BigInteger numerator, BigInteger denominator) = Scaled(value, scale);
            BigInteger expected = (2 * numerator + denominator) / (2 * denominator) * (value < 0 ? -1 : 1);
            bool fits = DecimalMath.TryRoundDouble(value, digits, scale, out Int128 result), expectedFits = BigInteger.Abs(expected) < Pow(digits);
            if (fits != expectedFits || (BigInteger)result != (expectedFits ? expected : 0)) Assert.Fail($"{value:R} at {scale} places of {digits} digits: {(fits ? result : "none")}, not {(expectedFits ? expected : "none")}");
        }
        foreach (double none in (double[])[double.NaN, double.PositiveInfinity, double.NegativeInfinity, double.MaxValue]) Assert.False(DecimalMath.TryRoundDouble(none, 38, 0, out _));
    }

    [Fact]
    public void Remainder_IsBigIntegers_WhateverTheDigits()
    {
        Random random = new(17);
        for (int round = 0; round < 200_000; round++)
        {
            Int128 a = Any(random), b = Any(random);
            if (b == 0) continue;
            int shift = random.Next(3) == 0 ? 0 : random.Next(39);
            (int shiftA, int shiftB) = random.Next(2) == 0 ? (shift, 0) : (0, shift);
            BigInteger expected = BigInteger.Remainder((BigInteger)a * Pow(shiftA), (BigInteger)b * Pow(shiftB));
            Assert.Equal(expected, (BigInteger)DecimalMath.Remainder(a, shiftA, b, shiftB));
        }
        // The sign is the dividend's.
        Assert.Equal(-1, (int)DecimalMath.Remainder(-7, 0, 3, 0));
        Assert.Equal(1, (int)DecimalMath.Remainder(7, 0, -3, 0));
        Assert.Equal(-1, (int)DecimalMath.Remainder(-7, 1, 3, 0)); // -70 by 3
        Assert.Equal(7, (int)DecimalMath.Remainder(7, 0, 3, 1)); // 7 by 30
    }

    /// <summary>A decimal of any size: few digits, all 38, around powers of two and ten, halves for the rounding.</summary>
    private static Int128 Any(Random random, int digits = 38)
    {
        Int128 limit = PowersOfTen.Int128s[digits] - 1;
        Int128 value = random.Next(8) switch
        {
            0 => random.Next(-3, 4),
            1 => limit - random.Next(3),
            2 => (Int128.One << random.Next(126)) + random.Next(-1, 2),
            3 => PowersOfTen.Int128s[random.Next(digits)] * random.Next(1, 10) + random.Next(-1, 2),
            4 => PowersOfTen.Int128s[random.Next(digits)] * 5 * random.Next(1, 40),
            5 => random.NextInt64(),
            _ => new Int128((ulong)random.NextInt64(), (ulong)random.NextInt64()) >> random.Next(127),
        };
        value = Int128.Clamp(value, -limit, limit);
        return random.Next(2) == 0 ? value : -value;
    }

    [Fact]
    public void Int256_ProductsSumsAndQuotients()
    {
        Random random = new(1);
        UInt128 Wide() => random.Next(4) switch
        {
            0 => UInt128.MaxValue - (uint)random.Next(3),
            1 => (UInt128.One << random.Next(128)) - (uint)random.Next(2),
            2 => (ulong)random.NextInt64() >> random.Next(63),
            _ => new UInt128((ulong)random.NextInt64(long.MinValue, long.MaxValue), (ulong)random.NextInt64(long.MinValue, long.MaxValue)) >> random.Next(128),
        };
        for (int i = 0; i < 200_000; i++)
        {
            UInt128 a = Wide(), b = Wide(), divisor = Wide();
            Int256Bits product = Int256Math.Multiply(a, b);
            Assert.Equal((BigInteger)a * b, Of(product));
            Int256Bits sum = Int256Math.Add(product, new Int256Bits { P0 = ulong.MaxValue, P1 = ulong.MaxValue, P2 = (ulong)a });
            Assert.Equal(((BigInteger)a * b + ((BigInteger)(ulong)a << 128 | UInt128.MaxValue)) % (BigInteger.One << 256), Of(sum));
            if (divisor == 0) continue;
            Int256Bits quotient = Int256Math.DivRem(sum, divisor, out UInt128 rest);
            Assert.Equal(BigInteger.DivRem(Of(sum), divisor, out BigInteger left), Of(quotient));
            Assert.Equal(left, rest);
        }
        Assert.Throws<DivideByZeroException>(() => Int256Math.DivRem(default, 0, out _));
    }

    [Fact]
    public void EveryOperation_IsExactAndRoundedOnce()
    {
        Random random = new(2);
        int refused = 0;
        void Same(BigInteger expected, int digits, bool fits, Int128 actual, string what)
        {
            bool should = BigInteger.Abs(expected) < Pow(digits);
            if (!should) refused++;
            Assert.True(should == fits && (!fits || expected == actual), $"{what}: {(fits ? actual : "refused")}, not {expected}");
        }
        for (int i = 0; i < 200_000; i++)
        {
            Int128 a = Any(random), b = Any(random);
            int up = random.Next(39), up2 = random.Next(39), any = random.Next(-38, 39), far = random.Next(77), digits = random.Next(1, 39);
            Same(a * Pow(up) + b * Pow(up2), 38, DecimalMath.TryAdd(a, up, b, up2, out Int128 r), r, $"{a}e{up} + {b}e{up2}");
            Same(Shifted((BigInteger)a * b, any), 38, DecimalMath.TryMultiply(a, b, any, out r), r, $"{a} * {b} e{any}");
            if (b != 0) Same(Rounded(a * Pow(far), b), 38, DecimalMath.TryDivide(a, b, far, out r), r, $"{a} e{far} / {b}");
            Same(Shifted(a, any), digits, DecimalMath.TryRescale(a, any, digits, out r), r, $"{a} e{any}, {digits} digits");
            Assert.Equal(BigInteger.Abs(a).ToString().Length, DecimalMath.Digits(a));
        }
        Assert.InRange(refused, 100_000, 700_000);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Blocks

    /// <summary>A column of decimals of at most <paramref name="digits"/> digits, in one of the encodings; null rows hold any bits.</summary>
    private static ColumnBlock Column(Random random, int length, int digits, BlockScratch scratch, out BigInteger?[] values)
    {
        int encoding = random.Next(6);
        values = new BigInteger?[length];
        if (encoding == 5 && random.Next(3) == 0) return ColumnBlock.Nulls(length);
        int entries = encoding switch { 0 => 1, 1 => random.Next(1, 20), _ => length };
        bool nulls = random.Next(2) == 0;
        Int128* data = scratch.RentPointer<Int128>(entries);
        ulong* valid = nulls ? scratch.RentPointer<ulong>(Masks.Words(entries)) : null;
        if (nulls) new Span<ulong>(valid, Masks.Words(entries)).Clear();
        var all = new BigInteger?[entries];
        bool garbage = random.Next(4) == 0;
        for (int i = 0; i < entries; i++)
        {
            data[i] = Any(random, random.Next(1, digits + 1));
            if (nulls && random.Next(3) == 0)
            {
                if (garbage) data[i] = random.Next(2) == 0 ? Int128.MinValue : Int128.MaxValue;
                continue;
            }
            if (nulls) valid[i >> 6] |= 1UL << (i & 63);
            all[i] = data[i];
        }
        ColumnBlock block = ColumnBlock.Flat(StorageType.Int128, data, valid, encoding == 1 ? entries : length);
        if (encoding == 0)
        {
            block.Encoding = BlockEncoding.Constant;
            Array.Fill(values, all[0]);
            return block;
        }
        if (encoding != 1)
        {
            values = all;
            return block;
        }
        ColumnBlock* dictionary = scratch.RentPointer<ColumnBlock>(1);
        *dictionary = block;
        int* indices = scratch.RentPointer<int>(length);
        for (int i = 0; i < length; i++) values[i] = all[indices[i] = random.Next(entries)];
        return new() { Storage = StorageType.Int128, Encoding = BlockEncoding.Dictionary, Length = length, Values = indices, Entries = dictionary, EntriesId = 1 };
    }

    private static bool Bit(ulong* mask, int row) => (mask[row >> 6] >> (row & 63) & 1) != 0;

    /// <summary>The rows of a result: values where <paramref name="expected"/> has them, failed where they do not fit, null elsewhere, the bound right.</summary>
    private static void Check(ColumnBlock actual, ulong* failed, BigInteger?[] expected, Func<BigInteger, bool> fits, string what)
    {
        Assert.Equal(expected.Length, actual.Length);
        ulong[] valid = new ulong[Masks.Words(expected.Length)];
        if (actual.LoadValid(valid)) Masks.Fill(valid, expected.Length, true);
        for (int i = 0; i < expected.Length; i++)
        {
            bool isValid = (valid[i >> 6] >> (i & 63) & 1) != 0, isFailed = failed != null && Bit(failed, i);
            Assert.True(isValid == expected[i] is not null, $"{what}, row {i}: {(isValid ? "a value" : "null")}, not {expected[i]?.ToString() ?? "null"}");
            if (expected[i] is not { } value) Assert.False(isFailed, $"{what}, row {i}: a null failed");
            else
            {
                Assert.True(isFailed == !fits(value), $"{what}, row {i}: {(isFailed ? "failed" : "given")} for {value}");
                if (!isFailed) Assert.True(value == Number(actual, i), $"{what}, row {i}: {Number(actual, i)}, not {value}");
            }
        }
        if (failed != null && expected.Length > 0) Assert.True(new ReadOnlySpan<ulong>(failed, valid.Length)[^1] <= Masks.LastWord(expected.Length), "bits past the last row");
        if (actual.Storage != StorageType.Int128 || actual.Bound == 0) return;
        foreach (Int128 v in actual.As<Int128>()) Assert.True(BigInteger.Abs(v) <= BigInteger.One << actual.Bound, $"{what}: {v} is beyond 2^{actual.Bound}");
    }

    private static BigInteger Number(in ColumnBlock block, int row)
    {
        int at = block.IndexOf(row);
        ref readonly ColumnBlock values = ref block.Encoding == BlockEncoding.Dictionary ? ref *block.Entries : ref block;
        return values.Storage switch
        {
            StorageType.Int128 => ((Int128*)values.Values)[at],
            StorageType.Int8 => ((sbyte*)values.Values)[at],
            StorageType.UInt16 => ((ushort*)values.Values)[at],
            StorageType.Int32 => ((int*)values.Values)[at],
            StorageType.Int64 => ((long*)values.Values)[at],
            StorageType.UInt64 => ((ulong*)values.Values)[at],
            var other => throw new NotSupportedException(other.ToString()),
        };
    }

    [Fact]
    public void Blocks_GiveWhatTheRowsGive()
    {
        using BlockScratch scratch = new();
        static bool Fits(BigInteger v) => BigInteger.Abs(v) < s_limit;
        for (int round = 0; round < 6000; round++)
        {
            Random random = new(round);
            scratch.Reset();
            int length = random.Next(4) == 0 ? random.Next(3) : random.Next(1, 200);
            int digitsA = random.Next(1, 39), digitsB = random.Next(1, 39);
            ColumnBlock a = Column(random, length, digitsA, scratch, out BigInteger?[] x), b = Column(random, length, digitsB, scratch, out BigInteger?[] y);
            int most = random.Next(3) == 0 ? 38 : 6;
            int upA = random.Next(most + 1), upB = random.Next(most + 1), any = random.Next(-most, most + 1), far = random.Next(4) == 0 ? random.Next(77) : random.Next(most + 1), digits = random.Next(1, 39);
            bool subtract = random.Next(2) == 0;
            string what = $"round {round}: ";
            BigInteger?[] Rows(Func<BigInteger, BigInteger, BigInteger?> value) => [.. x.Zip(y, (p, q) => p is { } l && q is { } r ? value(l, r) : null)];
            BigInteger?[] Each(Func<BigInteger, BigInteger> value) => [.. x.Select(p => p is { } v ? value(v) : (BigInteger?)null)];

            Check(DecimalBlocks.Add(ref a, upA, ref b, upB, subtract, scratch, out ulong* failed), failed, Rows((l, r) => l * Pow(upA) + (subtract ? -r : r) * Pow(upB)), Fits, what + "add");
            Check(DecimalBlocks.Multiply(ref a, ref b, any, scratch, out failed), failed, Rows((l, r) => Shifted(l * r, any)), Fits, what + $"multiply e{any}");
            Check(DecimalBlocks.Divide(ref a, ref b, far, scratch, out failed), failed, Rows((l, r) => r.IsZero ? null : Rounded(l * Pow(far), r)), Fits, what + $"divide e{far}");
            ColumnBlock rescaled = DecimalBlocks.Rescale(ref a, any, digits, scratch, out failed);
            Check(rescaled, failed, Each(v => Shifted(v, any)), v => BigInteger.Abs(v) < Pow(digits), what + $"rescale e{any} to {digits}");
            if (failed != null) Check(DecimalBlocks.Without(rescaled, failed, scratch), null, Each(v => Shifted(v, any)).Select(v => v is { } w && BigInteger.Abs(w) < Pow(digits) ? v : null).ToArray(), static _ => true, what + "without");
            BigInteger Away(BigInteger v) => any >= 0 ? v * Pow(any) : (BigInteger.Abs(v) + Pow(-any) / 2) / Pow(-any) * v.Sign;
            Check(DecimalBlocks.Rescale(ref a, any, digits, scratch, out failed, awayFromZero: true), failed, Each(Away), v => BigInteger.Abs(v) < Pow(digits), what + $"rescale away e{any} to {digits}");
            Check(DecimalBlocks.Negate(ref a, scratch), null, Each(static v => -v), Fits, what + "negate");
            Check(DecimalBlocks.Abs(ref a, scratch), null, Each(BigInteger.Abs), Fits, what + "abs");

            int scale = random.Next(4) == 0 ? random.Next(39) : random.Next(5);
            ToIntegers<sbyte>();
            ToIntegers<ushort>();
            ToIntegers<int>();
            ToIntegers<long>();
            ToIntegers<ulong>();
            void ToIntegers<T>() where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
            {
                BigInteger least = BigInteger.CreateChecked(T.MinValue), greatest = BigInteger.CreateChecked(T.MaxValue);
                ColumnBlock whole = DecimalBlocks.ToIntegers<T>(ref a, scale, scratch, out ulong* outside);
                Check(whole, outside, Each(v => BigInteger.Divide(v, Pow(scale))), v => v >= least && v <= greatest, what + $"to {typeof(T).Name}, scale {scale}");
                if (outside == null && a.Storage != StorageType.Null) Check(DecimalBlocks.FromIntegers(whole, scratch), null, Each(v => BigInteger.Divide(v, Pow(scale))), Fits, what + $"from {typeof(T).Name}");
            }

            ColumnBlock doubles = DecimalBlocks.ToFloating<double>(ref a, scale, scratch), floats = DecimalBlocks.ToFloating<float>(ref a, scale, scratch);
            for (int i = 0; i < length; i++)
            {
                if (x[i] is not { } v) continue;
                string text = $"{v}E-{scale}";
                Assert.Equal(double.Parse(text, System.Globalization.CultureInfo.InvariantCulture), doubles.As<double>()[doubles.IndexOf(i)]);
                Assert.Equal(float.Parse(text, System.Globalization.CultureInfo.InvariantCulture), floats.As<float>()[floats.IndexOf(i)]);
            }
        }
    }

    [Fact]
    public void IntegersBeyondTheTarget_AreNamed()
    {
        using BlockScratch scratch = new();
        Random random = new(4);
        for (int round = 0; round < 500; round++)
        {
            scratch.Reset();
            int length = random.Next(1, 150);
            long* values = scratch.RentPointer<long>(length);
            ulong* valid = scratch.RentPointer<ulong>(Masks.Words(length));
            new Span<ulong>(valid, Masks.Words(length)).Clear();
            var expected = new BigInteger?[length];
            for (int i = 0; i < length; i++)
            {
                values[i] = random.Next(round % 3 == 0 ? 2 : 9) switch { 0 => -1, 1 => random.Next(128), 2 => 1L << 31, 3 => int.MinValue, 4 => int.MaxValue, 5 => long.MinValue, 6 => uint.MaxValue, 7 => 1L << 32, _ => -128 };
                if (random.Next(5) == 0) continue;
                valid[i >> 6] |= 1UL << (i & 63);
                expected[i] = values[i];
            }
            ColumnBlock block = ColumnBlock.Flat(StorageType.Int64, values, valid, length);
            Check(DecimalBlocks.Integers<long, int>(block, scratch, out ulong* failed), failed, expected, static v => v >= int.MinValue && v <= int.MaxValue, "to Int32");
            Check(DecimalBlocks.Integers<long, ulong>(block, scratch, out failed), failed, expected, static v => v.Sign >= 0, "to UInt64");
            Check(DecimalBlocks.Integers<long, sbyte>(block, scratch, out failed), failed, expected, static v => v >= sbyte.MinValue && v <= sbyte.MaxValue, "to Int8");
            // The same bits read as unsigned.
            block.Storage = StorageType.UInt64;
            BigInteger?[] unsigned = [.. expected.Select(static v => v is { } s ? (BigInteger)(ulong)(long)s : (BigInteger?)null)];
            Check(DecimalBlocks.Integers<ulong, long>(block, scratch, out failed), failed, unsigned, static v => v <= long.MaxValue, "from UInt64");
        }
    }

    [Fact]
    public void ABound_HoldsEveryValue_AndIsTheLeast()
    {
        Assert.Equal(1, DecimalBlocks.BoundOf([]));
        Random random = new(5);
        for (int round = 0; round < 20_000; round++)
        {
            Int128[] values = [.. Enumerable.Range(0, random.Next(1, 12)).Select(_ => Any(random, random.Next(1, 39)))];
            BigInteger most = values.Max(static v => BigInteger.Abs(v));
            int bound = DecimalBlocks.BoundOf(values);
            Assert.True(most <= BigInteger.One << bound, $"{most} beyond 2^{bound}");
            Assert.True(bound == 1 || most >= BigInteger.One << (bound - 1), $"{most} within 2^{bound - 1}, not only 2^{bound}");
        }
    }
}
