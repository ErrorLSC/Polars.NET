using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Sazanami.Blocks;

/// <summary>Some values, wherever they lie.</summary>
internal readonly unsafe struct ValueRun<T>(T* values, int length) where T : unmanaged
{
    public T* Values => values;

    public int Length => length;
}

/// <summary>
/// The value at a place among many, were they in order, without putting them in order: a sample tells two values the wanted one lies between, one pass over all of
/// them counts those below and takes out the few between the two, and the same is done with these. The values lie in any number of runs, are only read
/// (others may read them meanwhile), and are gone through by several threads. NaN are the largest, -0 comes before 0, as <see cref="AggregateKernels.Order"/> has it.
/// </summary>
internal static unsafe class PlaceSelect
{
    /// <summary>So many are copied and sorted.</summary>
    internal const int Sorted = 8192;

    /// <summary>The values a thread goes through at a time.</summary>
    private const int Share = 1 << 18;

    private const int MostSampled = 32768;

    /// <summary>The value at <paramref name="place"/>, counted from 0, and with <paramref name="next"/> the one behind it (else that is of no meaning).</summary>
    public static (T At, T Next) Find<T>(ReadOnlySpan<ValueRun<T>> runs, int place, bool next, int threads) where T : unmanaged, INumber<T>
    {
        if (typeof(T) == typeof(double)) return Of<double, long, OfDoubles>(runs, place, next, threads);
        if (typeof(T) == typeof(float)) return Of<float, int, OfSingles>(runs, place, next, threads);
        if (typeof(T) == typeof(Half)) return Of<Half, short, OfHalves>(runs, place, next, threads);
        if (typeof(T) == typeof(long)) return Of<long, long, Same<long>>(runs, place, next, threads);
        if (typeof(T) == typeof(int)) return Of<int, int, Same<int>>(runs, place, next, threads);
        if (typeof(T) == typeof(short)) return Of<short, short, Same<short>>(runs, place, next, threads);
        if (typeof(T) == typeof(sbyte)) return Of<sbyte, sbyte, Same<sbyte>>(runs, place, next, threads);
        if (typeof(T) == typeof(ulong)) return Of<ulong, ulong, Same<ulong>>(runs, place, next, threads);
        if (typeof(T) == typeof(uint)) return Of<uint, uint, Same<uint>>(runs, place, next, threads);
        if (typeof(T) == typeof(ushort)) return Of<ushort, ushort, Same<ushort>>(runs, place, next, threads);
        if (typeof(T) == typeof(byte)) return Of<byte, byte, Same<byte>>(runs, place, next, threads);
        if (typeof(T) == typeof(Int128)) return Of<Int128, Int128, Same<Int128>>(runs, place, next, threads);
        throw new NotSupportedException($"No order of {typeof(T).Name} values is known.");

        // The runs as those of the type T is.
        static (T, T) Of<TValue, TKey, TOrder>(ReadOnlySpan<ValueRun<T>> runs, int place, bool next, int threads)
            where TValue : unmanaged
            where TKey : unmanaged, IBinaryInteger<TKey>, IMinMaxValue<TKey>
            where TOrder : struct, IOrder<TValue, TKey>
        {
            long count = 0;
            foreach (ValueRun<T> run in runs) count += run.Length;
            ArgumentOutOfRangeException.ThrowIfNegative(place);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(place, count);
            if (next) ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(place + 1L, count);
            fixed (ValueRun<T>* all = runs)
            {
                var (at, behind) = Keyed<TValue, TKey, TOrder>((ValueRun<TValue>*)all, runs.Length, count, place, next, threads);
                TValue first = TOrder.Back(at), second = TOrder.Back(behind);
                return (Unsafe.As<TValue, T>(ref first), Unsafe.As<TValue, T>(ref second));
            }
        }
    }

    /// <summary>Values as integers of the same order, and back.</summary>
    private interface IOrder<TValue, TKey>
    {
        static abstract TKey Of(TValue value);

        static abstract TValue Back(TKey key);
    }

    private readonly struct Same<T> : IOrder<T, T>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static T Of(T value) => value;

        public static T Back(T key) => key;
    }

    // The bits as they are at and above 0, all but the sign turned over below it; every NaN the largest.
    private readonly struct OfDoubles : IOrder<double, long>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static long Of(double value)
        {
            long bits = BitConverter.DoubleToInt64Bits(value);
            return double.IsNaN(value) ? long.MaxValue : bits ^ (bits >> 63 & long.MaxValue);
        }

        public static double Back(long key) => BitConverter.Int64BitsToDouble(key ^ (key >> 63 & long.MaxValue));
    }

    private readonly struct OfSingles : IOrder<float, int>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Of(float value)
        {
            int bits = BitConverter.SingleToInt32Bits(value);
            return float.IsNaN(value) ? int.MaxValue : bits ^ (bits >> 31 & int.MaxValue);
        }

        public static float Back(int key) => BitConverter.Int32BitsToSingle(key ^ (key >> 31 & int.MaxValue));
    }

    private readonly struct OfHalves : IOrder<Half, short>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static short Of(Half value)
        {
            short bits = BitConverter.HalfToInt16Bits(value);
            return Half.IsNaN(value) ? short.MaxValue : (short)(bits ^ (bits >> 15 & short.MaxValue));
        }

        public static Half Back(short key) => BitConverter.Int16BitsToHalf((short)(key ^ (key >> 15 & short.MaxValue)));
    }

    private static (TKey At, TKey Next) Keyed<TValue, TKey, TOrder>(ValueRun<TValue>* runs, int length, long count, long place, bool next, int threads)
        where TValue : unmanaged
        where TKey : unmanaged, IBinaryInteger<TKey>, IMinMaxValue<TKey>
        where TOrder : struct, IOrder<TValue, TKey>
    {
        if (count <= Sorted)
        {
            using NativeArray<TKey> all = new((int)count);
            int at = 0;
            for (int r = 0; r < length; r++)
            {
                for (int i = 0; i < runs[r].Length; i++) all.At(at++) = TOrder.Of(runs[r].Values[i]);
            }
            Span<TKey> keys = all.AsSpan(0, at);
            keys.Sort();
            return (keys[(int)place], next ? keys[(int)place + 1] : default);
        }
        var (low, high) = Around<TValue, TKey, TOrder>(runs, length, count, place);
        while (true)
        {
            using Passed<TKey> passed = Pass<TValue, TKey, TOrder>(runs, length, count, low, high, threads);
            // In order: those below `low`, those equal to it, those taken out, those equal to `high`, the others.
            long lows = passed.Below + passed.Lows, between = lows + passed.Between, highs = between + passed.Highs;
            if (place < passed.Below)
            {
                (low, high) = (TKey.MinValue, low); // the sample was not like the rest
                continue;
            }
            if (place >= highs)
            {
                (low, high) = (high, TKey.MaxValue);
                continue;
            }
            bool both = next && place >= lows && place + 1 < between; // the two of them are among those taken out
            TKey found, behind = default;
            if (place < lows) found = low;
            else if (place >= between) found = high;
            else
            {
                ValueRun<TKey>[] taken = passed.Runs();
                fixed (ValueRun<TKey>* few = taken) (found, behind) = Keyed<TKey, TKey, Same<TKey>>(few, taken.Length, passed.Between, place - lows, both, threads);
            }
            if (!next || both) return (found, behind);
            if (place + 1 < lows) return (found, low);
            if (place + 1 >= between && place + 1 < highs) return (found, high);
            // One is the last of its kind and the next of another: it is looked for by itself.
            return (found, Keyed<TValue, TKey, TOrder>(runs, length, count, place + 1, next: false, threads).At);
        }
    }

    // Two values the one at a place is nearly always between, or equal to one of: those of a sample some standard deviations from where it lies there.
    private static (TKey Low, TKey High) Around<TValue, TKey, TOrder>(ValueRun<TValue>* runs, int length, long count, long place)
        where TValue : unmanaged
        where TKey : unmanaged, IBinaryInteger<TKey>, IMinMaxValue<TKey>
        where TOrder : struct, IOrder<TValue, TKey>
    {
        int sampled = (int)Math.Min(MostSampled, count / 8);
        using NativeArray<TKey> sample = new(sampled);
        long stride = count / sampled, before = 0;
        ulong state = 0x9E3779B97F4A7C15;
        for (int s = 0, r = 0; s < sampled; s++)
        {
            // One of each stretch, anywhere in it: what repeats at a distance does not make the sample one-sided.
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            long at = s * stride + (long)(state % (ulong)stride);
            while (at - before >= runs[r].Length) before += runs[r++].Length;
            sample.At(s) = TOrder.Of(runs[r].Values[at - before]);
        }
        Span<TKey> keys = sample.AsSpan(0, sampled);
        keys.Sort();
        double share = (place + 0.5) / count, middle = share * sampled, apart = 4 * Math.Sqrt(sampled * share * (1 - share)) + 2;
        int low = (int)Math.Floor(middle - apart), high = (int)Math.Ceiling(middle + apart);
        return (low < 0 ? TKey.MinValue : keys[low], high >= sampled ? TKey.MaxValue : keys[high]);
    }

    // Counts of the values on both sides of two, and those between them.
    private sealed class Passed<TKey> : IDisposable where TKey : unmanaged
    {
        private readonly List<(NativeArray<TKey> Keys, int Count)> _taken = [];

        public long Below { get; private set; }

        public long Lows { get; private set; }

        public long Between { get; private set; }

        public long Highs { get; private set; }

        public void Add(Taker<TKey> taker)
        {
            lock (_taken)
            {
                Below += taker.Below;
                Lows += taker.Lows;
                Between += taker.Count;
                Highs += taker.Highs;
                _taken.Add((taker.Keys, taker.Count));
            }
        }

        public ValueRun<TKey>[] Runs() => [.. _taken.Where(static t => t.Count > 0).Select(static t => new ValueRun<TKey>(t.Keys.Pointer, t.Count))];

        public void Dispose() => _taken.ForEach(static t => t.Keys.Dispose());
    }

    // What one thread found.
    private sealed class Taker<TKey> where TKey : unmanaged
    {
        public NativeArray<TKey> Keys { get; } = new();

        public int Count { get; set; }

        public long Below { get; set; }

        public long Lows { get; set; }

        public long Highs { get; set; }
    }

    private static Passed<TKey> Pass<TValue, TKey, TOrder>(ValueRun<TValue>* runs, int length, long count, TKey low, TKey high, int threads)
        where TValue : unmanaged
        where TKey : unmanaged, IBinaryInteger<TKey>, IMinMaxValue<TKey>
        where TOrder : struct, IOrder<TValue, TKey>
    {
        Passed<TKey> passed = new();
        try
        {
            int shares = (int)((count + Share - 1) / Share);
            if (shares == 1 || threads == 1)
            {
                Taker<TKey> taker = new();
                try
                {
                    for (int r = 0; r < length; r++) Take<TValue, TKey, TOrder>(runs[r].Values, runs[r].Length, low, high, taker);
                }
                finally
                {
                    passed.Add(taker);
                }
                return passed;
            }
            long[] starts = new long[length];
            for (int r = 1; r < length; r++) starts[r] = starts[r - 1] + runs[r - 1].Length;
            WorkGroup.For(0, shares, threads, static () => new Taker<TKey>(), (s, taker) =>
            {
                long at = (long)s * Share, end = Math.Min(count, at + Share);
                // (Of runs without a value several start at one place: the last of them is the one with it.)
                int r = System.Array.BinarySearch(starts, at) is var found && found >= 0 ? found : ~found - 1;
                for (; at < end; r++)
                {
                    long from = at - starts[r];
                    int some = (int)Math.Min(end - at, runs[r].Length - from);
                    if (some <= 0) continue;
                    Take<TValue, TKey, TOrder>(runs[r].Values + from, some, low, high, taker);
                    at += some;
                }
            }, passed.Add);
            return passed;
        }
        catch
        {
            passed.Dispose();
            throw;
        }
    }

    private static void Take<TValue, TKey, TOrder>(TValue* values, int length, TKey low, TKey high, Taker<TKey> taker)
        where TValue : unmanaged
        where TKey : unmanaged, IBinaryInteger<TKey>, IMinMaxValue<TKey>
        where TOrder : struct, IOrder<TValue, TKey>
    {
        const int Step = 1024;
        int taken = taker.Count;
        long below = 0, lows = 0, highs = 0;
        for (int start = 0; start < length; start += Step)
        {
            int some = Math.Min(Step, length - start);
            taker.Keys.Grow(taken + some, taken);
            TKey* keys = taker.Keys.Pointer + taken;
            TValue* from = values + start;
            int kept = 0, under = 0, upToLow = 0, upToHigh = 0, belowHigh = 0;
            for (int i = 0; i < some; i++)
            {
                TKey key = TOrder.Of(from[i]);
                int atLow = key <= low ? 1 : 0, toHigh = key < high ? 1 : 0;
                keys[kept] = key;
                kept += toHigh & (atLow ^ 1);
                under += key < low ? 1 : 0;
                upToLow += atLow;
                belowHigh += toHigh;
                upToHigh += key <= high ? 1 : 0;
            }
            taken += kept;
            below += under;
            lows += upToLow - under;
            highs += upToHigh - belowHigh;
        }
        taker.Count = taken;
        taker.Below += below;
        taker.Lows += lows;
        // (With both the same value its equals are counted once.)
        taker.Highs += low == high ? 0 : highs;
    }
}
