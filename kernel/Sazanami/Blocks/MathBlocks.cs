using System.Numerics;
using System.Numerics.Tensors;

namespace Kaminari.Sazanami.Blocks;

/// <summary>A function of one floating number, as IEEE 754 and .NET's <see cref="Math"/> have it.</summary>
internal enum MathFunction : byte
{
    Floor,
    Ceiling,
    Truncate,
    Sqrt,
    Cbrt,
    Exp,

    /// <summary>The natural logarithm.</summary>
    Log,
    Log2,
    Log10,
    Sin,
    Cos,
    Tan,
    Asin,
    Acos,
    Atan,
    Sinh,
    Cosh,
    Tanh,
}

/// <summary>A function of two floating numbers.</summary>
internal enum MathFunction2 : byte
{
    /// <summary>The logarithm of the first to the base that the second is (<see cref="Math.Log(double, double)"/>).</summary>
    Log,
    Pow,
    Atan2,
}

/// <summary>
/// Functions of floating numbers by blocks; null where an operand is. The whole numbers and the square root are exact,
/// and computed by vectors; the others are computed value by value by the platform's own functions, so that a value
/// gives the same result wherever in a block it stands.
/// </summary>
internal static unsafe class MathBlocks
{
    public static ColumnBlock Map<T>(in ColumnBlock block, MathFunction function, BlockScratch scratch, MapMemo? memo = null) where T : unmanaged, IBinaryFloatingPointIeee754<T> =>
        MapKernel.Run(block, StorageTypes.Of<T>(), new EachOf<T>(function), scratch, out _, memo);

    // (A null's number is computed too: it costs less than to ask.)
    private readonly struct EachOf<T>(MathFunction function) : IBlockMap where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        public ColumnBlock Of(in ColumnBlock flat, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            int length = flat.Length;
            T* target = scratch.RentPointer<T>(length); // every value is written
            ReadOnlySpan<T> values = flat.As<T>();
            Span<T> results = new(target, length);
            switch (function)
            {
                case MathFunction.Floor: TensorPrimitives.Floor(values, results); break;
                case MathFunction.Ceiling: TensorPrimitives.Ceiling(values, results); break;
                case MathFunction.Truncate: TensorPrimitives.Truncate(values, results); break;
                case MathFunction.Sqrt: TensorPrimitives.Sqrt(values, results); break;
                case MathFunction.Cbrt: Each<Cbrt>(values, results); break;
                case MathFunction.Exp: Each<Exp>(values, results); break;
                case MathFunction.Log: Each<Log>(values, results); break;
                case MathFunction.Log2: Each<Log2>(values, results); break;
                case MathFunction.Log10: Each<Log10>(values, results); break;
                case MathFunction.Sin: Each<Sin>(values, results); break;
                case MathFunction.Cos: Each<Cos>(values, results); break;
                case MathFunction.Tan: Each<Tan>(values, results); break;
                case MathFunction.Asin: Each<Asin>(values, results); break;
                case MathFunction.Acos: Each<Acos>(values, results); break;
                case MathFunction.Atan: Each<Atan>(values, results); break;
                case MathFunction.Sinh: Each<Sinh>(values, results); break;
                case MathFunction.Cosh: Each<Cosh>(values, results); break;
                case MathFunction.Tanh: Each<Tanh>(values, results); break;
                default: throw new ArgumentOutOfRangeException(nameof(function));
            }
            return ColumnBlock.Flat(StorageTypes.Of<T>(), target, flat.Valid, length);

            static void Each<TOp>(ReadOnlySpan<T> values, Span<T> results) where TOp : struct, IOne
            {
                for (int i = 0; i < values.Length; i++) results[i] = TOp.Of(values[i]);
            }
        }
    }

    /// <summary>The whole part of each floating number as an integer: the nearest the type has for one beyond its range, 0 for a NaN (.NET's conversion); null where the number is.</summary>
    public static ColumnBlock Saturated<TFrom, T>(in ColumnBlock block, BlockScratch scratch) where TFrom : unmanaged, IBinaryFloatingPointIeee754<TFrom> where T : unmanaged, INumber<T>
    {
        ColumnBlock flat = BlockKernels.Flatten(block, StorageTypes.Of<TFrom>(), scratch);
        T* target = scratch.RentPointer<T>(flat.Length); // every value is written
        TensorPrimitives.ConvertSaturating(flat.As<TFrom>(), new Span<T>(target, flat.Length));
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, flat.Valid, flat.Length);
    }

    /// <summary>The exponent of each double to the base 2, as an Int32 (<see cref="Math.ILogB"/>: <see cref="int.MinValue"/> for a zero, <see cref="int.MaxValue"/> for NaN and the infinities); null where the number is.</summary>
    public static ColumnBlock Exponents(in ColumnBlock block, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(block, StorageType.Float64, scratch);
        int* target = scratch.RentPointer<int>(flat.Length); // every value is written
        TensorPrimitives.ILogB(flat.As<double>(), new Span<int>(target, flat.Length));
        return ColumnBlock.Flat(StorageType.Int32, target, flat.Valid, flat.Length);
    }

    /// <summary>
    /// An Int64 for each floating number whose order is .NET's order of the numbers (<see cref="Comparer{T}.Default"/>): NaN (any
    /// sign, any payload) before every number, -0.0 the same as 0.0, the numbers by value; null where the number is. A number is
    /// read as a double: the bits of a positive one ascend with it as a signed integer, those of a negative one once its
    /// magnitude is flipped.
    /// </summary>
    public static ColumnBlock OrderKeys<T>(in ColumnBlock block, BlockScratch scratch) where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        ColumnBlock flat = BlockKernels.Flatten(block, StorageTypes.Of<T>(), scratch);
        int length = flat.Length;
        long* target = scratch.RentPointer<long>(length); // every value is written
        ReadOnlySpan<T> values = flat.As<T>();
        for (int i = 0; i < values.Length; i++) target[i] = OrderKey(double.CreateTruncating(values[i]));
        return ColumnBlock.Flat(StorageType.Int64, target, flat.Valid, length);
    }

    /// <summary>The key of one number (<see cref="OrderKeys"/>).</summary>
    public static long OrderKey(double value)
    {
        if (double.IsNaN(value)) return long.MinValue;
        long bits = BitConverter.DoubleToInt64Bits(value == 0 ? 0d : value);
        return bits < 0 ? bits ^ long.MaxValue : bits;
    }

    public static ColumnBlock Map<T>(in ColumnBlock first, in ColumnBlock second, MathFunction2 function, BlockScratch scratch) where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        if (first.Length != second.Length) throw new ArgumentException($"Blocks of {first.Length} and {second.Length} rows.");
        ColumnBlock a = BlockKernels.Flatten(first, StorageTypes.Of<T>(), scratch), b = BlockKernels.Flatten(second, StorageTypes.Of<T>(), scratch);
        int length = a.Length;
        T* target = scratch.RentPointer<T>(length); // every value is written
        ReadOnlySpan<T> x = a.As<T>(), y = b.As<T>();
        Span<T> results = new(target, length);
        switch (function)
        {
            case MathFunction2.Log: Each<LogTo>(x, y, results); break;
            case MathFunction2.Pow: Each<Pow>(x, y, results); break;
            case MathFunction2.Atan2: Each<Atan2>(x, y, results); break;
            default: throw new ArgumentOutOfRangeException(nameof(function));
        }
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, BlockKernels.ValidInBoth(a, b, scratch), length);

        static void Each<TOp>(ReadOnlySpan<T> x, ReadOnlySpan<T> y, Span<T> results) where TOp : struct, ITwo
        {
            for (int i = 0; i < x.Length; i++) results[i] = TOp.Of(x[i], y[i]);
        }
    }

    /// <summary>A random number from 0 to 1, without 1, for each of <paramref name="rows"/> rows: each of the 2^53 there are at even distances is as likely.</summary>
    public static ColumnBlock Random(int rows, BlockScratch scratch)
    {
        double* target = scratch.RentPointer<double>(rows); // every row is written
        System.Random.Shared.NextBytes(new Span<byte>(target, checked(rows * sizeof(double))));
        for (int row = 0; row < rows; row++) target[row] = (((ulong*)target)[row] >> 11) * (1.0 / (1UL << 53));
        return ColumnBlock.Flat(StorageType.Float64, target, null, rows);
    }

    private interface IOne
    {
        static abstract T Of<T>(T x) where T : IFloatingPointIeee754<T>;
    }

    private interface ITwo
    {
        static abstract T Of<T>(T x, T y) where T : IFloatingPointIeee754<T>;
    }

    private readonly struct Cbrt : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Cbrt(x); }
    private readonly struct Exp : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Exp(x); }
    private readonly struct Log : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Log(x); }
    private readonly struct Log2 : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Log2(x); }
    private readonly struct Log10 : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Log10(x); }
    private readonly struct Sin : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Sin(x); }
    private readonly struct Cos : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Cos(x); }
    private readonly struct Tan : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Tan(x); }
    private readonly struct Asin : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Asin(x); }
    private readonly struct Acos : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Acos(x); }
    private readonly struct Atan : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Atan(x); }
    private readonly struct Sinh : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Sinh(x); }
    private readonly struct Cosh : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Cosh(x); }
    private readonly struct Tanh : IOne { public static T Of<T>(T x) where T : IFloatingPointIeee754<T> => T.Tanh(x); }
    private readonly struct LogTo : ITwo { public static T Of<T>(T x, T y) where T : IFloatingPointIeee754<T> => T.Log(x, y); }
    private readonly struct Pow : ITwo { public static T Of<T>(T x, T y) where T : IFloatingPointIeee754<T> => T.Pow(x, y); }
    private readonly struct Atan2 : ITwo { public static T Of<T>(T x, T y) where T : IFloatingPointIeee754<T> => T.Atan2(x, y); }
}
