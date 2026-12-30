using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Joining;

namespace Sazanami.Tests;

/// <summary>The nearest row of a key against a look at every row.</summary>
public sealed unsafe class NearestRowsTests
{
    private const int BlockRows = 2048;

    private enum Keyed { No, Close, Apart, Once }

    /// <summary>A side's rows: a key (null: none) and a value (null: none) each.</summary>
    private readonly record struct Side<T>(long?[] Keys, T?[] On) where T : unmanaged;

    [Fact]
    public void RowsAreFoundAsByLookingAtEach()
    {
        for (int round = 0; round < 400; round++)
        {
            Random random = new(round);
            Keyed keyed = (Keyed)random.Next(4);
            NearestSide side = (NearestSide)random.Next(3);
            bool equal = random.Next(2) == 0;
            // Rows in the order of their values at times, which are then not sorted.
            bool ascending = random.Next(3) == 0;
            int within = random.Next(3) == 0 ? random.Next(4) : -1;
            switch (random.Next(6))
            {
                case 0: Check(random, keyed, ascending, side, equal, within, within, static r => r.Next(8) switch { 0 => long.MinValue, 1 => long.MaxValue, _ => r.NextInt64(-30, 30) }); break;
                case 1: Check(random, keyed, ascending, side, equal, within, within, static r => r.Next(8) switch { 0 => 0UL, 1 => ulong.MaxValue, _ => (ulong)r.Next(60) }); break;
                case 2: Check(random, keyed, ascending, side, equal, within, within, static r => (sbyte)r.Next(-128, 128)); break;
                case 3: Check(random, keyed, ascending, side, equal, within, within, static r => r.Next(8) switch { 0 => Int128.MinValue, 1 => Int128.MaxValue, 2 => (Int128)1 << 70, _ => r.Next(-30, 30) }); break;
                case 4: Check(random, keyed, ascending, side, equal, within, within / 2.0, static r => r.Next(9) switch { 0 => double.NaN, 1 => -0.0, 2 => double.PositiveInfinity, 3 => double.NegativeInfinity, _ => r.Next(-30, 30) / 4.0 }); break;
                default: Check(random, keyed, ascending, side, equal, within, within, static r => r.Next(int.MinValue, int.MaxValue)); break;
            }
        }
    }

    private static void Check<T>(Random random, Keyed keyed, bool ascending, NearestSide side, bool equal, int within, double far, Func<Random, T> draw) where T : unmanaged, INumber<T>
    {
        double nulls = random.Next(3) * 0.1;
        int rows = random.Next(5) switch { 0 => 0, 1 => 1, 2 => 70, _ => random.Next(3000) }, keys = random.Next(1, 40);
        Side<T> build = Draw(rows), probe = Draw(random.Next(1, 3000));
        if (ascending) System.Array.Sort(build.On, build.Keys, Comparer<T?>.Create(static (a, b) => Order(a ?? default, b ?? default)));
        if (random.Next(2) == 0) System.Array.Sort(probe.On, probe.Keys, Comparer<T?>.Create(static (a, b) => Order(a ?? default, b ?? default)));
        Compare(build, probe, keyed != Keyed.No, side, equal, within, far, random.Next(1, 5), random.Next(3));

        Side<T> Draw(int count) => new(
            [.. Enumerable.Range(0, count).Select(i => random.NextDouble() < nulls ? null : keyed switch { Keyed.Once => (long?)i, Keyed.Close => random.Next(keys), _ => random.Next(keys) * 0x1234_5678_9ABCL })],
            [.. Enumerable.Range(0, count).Select(_ => random.NextDouble() < nulls ? (T?)null : draw(random))]);
    }

    /// <summary>A key of very many rows out of order, sorted by several threads, of values close together and far apart; and rows in order, looked at by as many.</summary>
    [Theory]
    [InlineData(false, 1000L)]
    [InlineData(false, long.MaxValue)]
    [InlineData(true, 1000L)]
    [InlineData(true, long.MaxValue)]
    public void ManyRowsOfAKey(bool keyed, long range)
    {
        Random random = new(5);
        const int Rows = 140_000;
        long?[] on = [.. Enumerable.Range(0, Rows).Select(_ => (long?)random.NextInt64(-range, range))], some = [.. on.Take(60), .. Enumerable.Range(0, 20).Select(_ => (long?)random.NextInt64(-range, range))];
        // One key of nearly all rows, and one of a few.
        long?[] Of(int count) => [.. Enumerable.Range(0, count).Select(static i => (long?)(i % 1000 == 7 ? 1 : 0))];
        foreach (NearestSide side in Enum.GetValues<NearestSide>())
        {
            Compare<long>(new(Of(Rows), on), new(Of(some.Length), some), keyed, side, equal: side != NearestSide.Above, -1, -1, threads: 4, leftOut: 0);
        }
        Compare<long>(new(Of(Rows), [.. on.Order()]), new(Of(some.Length), some), keyed, NearestSide.Below, equal: true, -1, -1, threads: 4, leftOut: 0);
    }

    private static int Order<T>(T a, T b) where T : INumber<T> => T.IsNaN(a) ? T.IsNaN(b) ? 0 : 1 : T.IsNaN(b) ? -1 : a.CompareTo(b);

    /// <summary>How far apart two values are; a NaN is as far from a number as an infinity is.</summary>
    private static (BigInteger Whole, double Floating) Distance<T>(T a, T b) where T : INumber<T>
    {
        if (Order(a, b) == 0) return default;
        if (a is not double x || b is not double y) return (BigInteger.Abs(BigInteger.CreateChecked(a) - BigInteger.CreateChecked(b)), 0);
        double apart = Math.Abs(x - y);
        return (0, double.IsNaN(apart) ? double.PositiveInfinity : apart);
    }

    private static int? Expected<T>(Side<T> build, T want, long? key, bool keyed, NearestSide side, bool equal, int within, double far) where T : unmanaged, INumber<T>
    {
        int? best = null;
        for (int row = 0; row < build.On.Length; row++)
        {
            if (build.On[row] is not { } value || keyed && (build.Keys[row] is null || build.Keys[row] != key)) continue;
            int order = Order(value, want);
            if (order == 0 && !equal || order > 0 && side == NearestSide.Below || order < 0 && side == NearestSide.Above) continue;
            if (within >= 0 && Distance(value, want) is var (whole, floating) && (whole > within || floating > far)) continue;
            if (best is not { } b)
            {
                best = row;
                continue;
            }
            T other = build.On[b]!.Value;
            int better = side switch
            {
                NearestSide.Below => Order(value, other),
                NearestSide.Above => Order(other, value),
                // On one side the one next to it, though both be infinitely far.
                _ when Order(value, want) * Order(other, want) > 0 => Order(value, want) < 0 ? Order(value, other) : Order(other, value),
                _ => Distance(other, want).CompareTo(Distance(value, want)) is not 0 and var nearer ? nearer : Order(value, other),
            };
            if (better > 0 || better == 0 && side != NearestSide.Above) best = row;
        }
        return best;
    }

    private static void Compare<T>(Side<T> build, Side<T> probe, bool keyed, NearestSide side, bool equal, int within, double far, int threads, int leftOut) where T : unmanaged, INumber<T>
    {
        using BlockScratch lasting = new(), scratch = new();
        NearestRule rule = new(side, equal, within < 0 ? null : (UInt128)within, within < 0 ? null : far);
        using NearestRows nearest = new(keyed ? new JoinKeys([Int64Type.Default], nullsEqual: false) : null, keyed ? [Block(build.Keys, lasting)] : [], Block(build.On, lasting), rule, threads);
        Assert.Equal(Enumerable.Range(0, build.On.Length).Count(i => build.On[i] is not null && (!keyed || build.Keys[i] is not null)), nearest.Rows);
        JoinTable.Memory memory = default;
        for (int start = 0; start < probe.On.Length; start += BlockRows)
        {
            scratch.Reset();
            int length = Math.Min(BlockRows, probe.On.Length - start);
            Span<ulong> wanted = scratch.RentMask(length);
            wanted.Clear();
            for (int i = 0; i < length; i++) wanted[i >> 6] |= IsWanted(start + i) ? 1UL << (i & 63) : 0;
            int* found = scratch.RentPointer<int>(length), counts = scratch.RentPointer<int>(length);
            nearest.Find(keyed ? [Block(probe.Keys.AsSpan(start, length), scratch)] : [], Block(probe.On.AsSpan(start, length), scratch), length, leftOut == 0 ? default : wanted, ref memory, scratch, found, counts);
            for (int i = 0; i < length; i++)
            {
                int? expected = IsWanted(start + i) && probe.On[start + i] is { } want ? Expected(build, want, probe.Keys[start + i], keyed, side, equal, within, far) : null;
                int? actual = counts[i] switch { 0 => null, 1 => found[i], var count => throw new InvalidOperationException($"{count} rows found") };
                if (expected != actual) Assert.Fail($"{typeof(T).Name}, {side}, equal {equal}, within {within}, keyed {keyed}, row {start + i} ({probe.On[start + i]}): found {actual}, not {expected}");
            }
        }

        bool IsWanted(int row) => leftOut == 0 || row % (leftOut + 1) != 0;
    }

    private static ColumnBlock Block<T>(ReadOnlySpan<T?> values, BlockScratch scratch) where T : unmanaged
    {
        T* all = scratch.RentPointer<T>(Math.Max(1, values.Length));
        ulong* valid = scratch.RentPointer<ulong>(Math.Max(1, Masks.Words(values.Length)));
        new Span<ulong>(valid, Masks.Words(values.Length)).Clear();
        int set = 0;
        for (int i = 0; i < values.Length; i++)
        {
            all[i] = values[i] ?? default;
            valid[i >> 6] |= values[i] is null ? 0 : 1UL << (i & 63);
            set += values[i] is null ? 0 : 1;
        }
        return ColumnBlock.Flat(StorageTypes.Of<T>(), all, set == values.Length ? null : valid, values.Length);
    }
}
