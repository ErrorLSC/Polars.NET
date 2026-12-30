using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

// Functions of one string or one value as functions of a block (IBlockMap): what a function says of a value, and the loop around it.
internal static unsafe partial class TextBlocks
{
    /// <summary>A part of a string: where it starts and how many bytes it has.</summary>
    internal interface IPart
    {
        /// <summary>Whether a string may have no such part, which is then of a length below 0: the row is null.</summary>
        static virtual bool MayLack => false;

        (int From, int Length) Of(ReadOnlySpan<byte> text, int row);
    }

    /// <summary>A string made of another, that of a row.</summary>
    internal interface IRewrite
    {
        /// <summary>Whether there may be nothing a string becomes, which is then written as a length below 0: the row is null.</summary>
        static virtual bool MayLack => false;

        /// <summary>The most bytes what <paramref name="text"/> becomes has: no more than it takes, where that is far from the text's own (the room for a block is the sum).</summary>
        int Most(ReadOnlySpan<byte> text, int row);

        /// <summary>Writes what <paramref name="text"/> becomes to the start of <paramref name="to"/>: the bytes written.</summary>
        int Write(ReadOnlySpan<byte> text, Span<byte> to, int row);
    }

    /// <summary>The text of a value.</summary>
    internal interface IShow<T> where T : unmanaged
    {
        /// <summary>The most bytes a value takes.</summary>
        int Most { get; }

        /// <summary>Writes <paramref name="value"/> to the start of <paramref name="to"/> (<see cref="Most"/> bytes at least): the bytes written.</summary>
        int Write(T value, Span<byte> to);
    }

    /// <summary>A value made of a string.</summary>
    internal interface IRead<T> where T : unmanaged
    {
        /// <summary>False where <paramref name="text"/> gives none: the row is refused.</summary>
        bool TryRead(ReadOnlySpan<byte> text, out T value);
    }

    /// <summary>A question to a string.</summary>
    internal interface ITest
    {
        bool Is(ReadOnlySpan<byte> text);
    }

    // (The loops keep the block, the function and the number of rows in locals: behind a reference each row would load them again.)

    /// <summary>Parts of strings as views of the same buffers: no byte is copied beside them.</summary>
    private readonly struct EachPart<TPart>(TPart part) : IBlockMap where TPart : struct, IPart
    {
        public ColumnBlock Of(in ColumnBlock given, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock flat = given;
            TPart own = part;
            int count = flat.Length;
            ColumnBlock result = flat;
            UInt128* target = scratch.RentPointer<UInt128>(flat.Length); // every view is written
            ulong* found = TPart.MayLack ? Bits(flat.Length, scratch) : null; // set by OR
            for (int row = 0; row < count; row++)
            {
                if (!IsSet(rows, row))
                {
                    target[row] = default;
                    continue;
                }
                var (from, length) = own.Of(flat.Bytes(row), row);
                if (TPart.MayLack)
                {
                    if (length < 0)
                    {
                        target[row] = default;
                        continue;
                    }
                    found[row >> 6] |= 1UL << (row & 63);
                }
                SetPart(target + row, flat, row, from, length);
            }
            result.Values = target;
            if (TPart.MayLack) result.Valid = found;
            return result;
        }
    }

    /// <summary>Strings written anew.</summary>
    private readonly struct EachMade<TMaker>(TMaker maker) : IBlockMap where TMaker : struct, IMaker
    {
        public ColumnBlock Of(in ColumnBlock given, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock flat = given;
            TMaker own = maker;
            int length = flat.Length;
            ColumnBlock result = Written(flat.Length, own.Most(flat, rows), scratch, room, out int used);
            result.Valid = flat.Valid;
            int size = (int)result.Buffers->Length;
            byte* bytes = result.Buffers->Pointer;
            UInt128* target = (UInt128*)result.Values;
            ulong* found = TMaker.MayLack ? Bits(flat.Length, scratch) : null; // set by OR
            if (TMaker.MayLack) result.Valid = found;
            for (int row = 0; row < length; row++)
            {
                target[row] = default;
                if (!IsSet(rows, row) || own.TryShort(flat, row, target + row)) continue;
                Span<byte> to = new(bytes + used, size - used);
                int written = own.Write(flat, row, to);
                if (TMaker.MayLack)
                {
                    if (written < 0) continue;
                    found[row >> 6] |= 1UL << (row & 63);
                }
                if (written > BytesTests.MaxInline)
                {
                    SetLong((int*)(target + row), bytes, ref used, written);
                    continue;
                }
                to[..written].CopyTo(new((byte*)(target + row) + 4, written));
                *(int*)(target + row) = written;
            }
            if (room is not null) *result.Buffers = room.End(used);
            return result;
        }
    }

    /// <summary>What writes a string for a row of a flat block.</summary>
    private interface IMaker
    {
        /// <summary>Whether a row may have no string, which is then written as a length below 0: the row is null.</summary>
        static virtual bool MayLack => false;

        /// <summary>The most bytes those of <paramref name="rows"/> take together.</summary>
        long Most(in ColumnBlock flat, ulong* rows);

        /// <summary>Writes the whole view of a row's short string to <paramref name="view"/>, where there is a quicker way to.</summary>
        bool TryShort(in ColumnBlock flat, int row, UInt128* view);

        int Write(in ColumnBlock flat, int row, Span<byte> to);
    }

    private readonly struct Rewriting<TRewrite>(TRewrite rewrite) : IMaker where TRewrite : struct, IRewrite
    {
        public static bool MayLack => TRewrite.MayLack;

        public long Most(in ColumnBlock flat, ulong* rows)
        {
            int length = flat.Length;
            long total = 0;
            for (int row = 0; row < length; row++) total += IsSet(rows, row) ? rewrite.Most(flat.Bytes(row), row) : 0;
            return total;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryShort(in ColumnBlock flat, int row, UInt128* view) => false;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int Write(in ColumnBlock flat, int row, Span<byte> to) => rewrite.Write(flat.Bytes(row), to, row);
    }

    private readonly struct Showing<T, TShow>(TShow show) : IMaker where T : unmanaged where TShow : struct, IShow<T>
    {
        public long Most(in ColumnBlock flat, ulong* rows) => (long)(rows == null ? flat.Length : Masks.Count(new(rows, Masks.Words(flat.Length)))) * show.Most;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryShort(in ColumnBlock flat, int row, UInt128* view) => false;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int Write(in ColumnBlock flat, int row, Span<byte> to) => show.Write(((T*)flat.Values)[row], to);
    }

    private readonly struct EachRead<T, TRead>(TRead read) : IBlockMap where T : unmanaged where TRead : struct, IRead<T>
    {
        public ColumnBlock Of(in ColumnBlock given, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock flat = given;
            TRead own = read;
            int length = flat.Length;
            T* target = scratch.RentPointer<T>(flat.Length); // every row is written
            for (int row = 0; row < length; row++)
            {
                target[row] = default;
                if (IsSet(rows, row) && !own.TryRead(flat.Bytes(row), out target[row])) MapKernel.Fail(ref failed, row, flat.Length, scratch);
            }
            return ColumnBlock.Flat(StorageTypes.Of<T>(), target, flat.Valid, flat.Length);
        }
    }

    private readonly struct EachTest<TTest>(TTest test) : IBlockMap where TTest : struct, ITest
    {
        public ColumnBlock Of(in ColumnBlock given, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock flat = given;
            TTest own = test;
            int length = flat.Length;
            ulong* holds = Bits(flat.Length, scratch); // set by OR
            for (int row = 0; row < length; row++)
            {
                if (IsSet(rows, row) && own.Is(flat.Bytes(row))) holds[row >> 6] |= 1UL << (row & 63);
            }
            return ColumnBlock.Flat(StorageType.Bit, holds, flat.Valid, flat.Length);
        }
    }

    private static ColumnBlock Parts<TPart>(in ColumnBlock texts, TPart part, BlockScratch scratch, MapMemo? memo, ReadOnlySpan<ulong> wanted = default) where TPart : struct, IPart =>
        MapKernel.Run(texts, StorageType.Views, new EachPart<TPart>(part), scratch, out _, memo, wanted);

    private static ColumnBlock Rewritten<TRewrite>(in ColumnBlock texts, TRewrite rewrite, BlockScratch scratch, MapMemo? memo, ReadOnlySpan<ulong> wanted) where TRewrite : struct, IRewrite =>
        MapKernel.Run(texts, StorageType.Views, new EachMade<Rewriting<TRewrite>>(new(rewrite)), scratch, out _, memo, wanted);

    private static ColumnBlock Shown<T, TShow>(in ColumnBlock values, TShow show, BlockScratch scratch, MapMemo? memo, ReadOnlySpan<ulong> wanted) where T : unmanaged where TShow : struct, IShow<T> =>
        MapKernel.Run(values, StorageTypes.Of<T>(), new EachMade<Showing<T, TShow>>(new(show)), scratch, out _, memo, wanted);

    private static ColumnBlock Read<T, TRead>(in ColumnBlock texts, TRead read, BlockScratch scratch, out ulong* failed, MapMemo? memo, ReadOnlySpan<ulong> wanted) where T : unmanaged where TRead : struct, IRead<T> =>
        MapKernel.Run(texts, StorageType.Views, new EachRead<T, TRead>(read), scratch, out failed, memo, wanted);

    private static ColumnBlock Tested<TTest>(in ColumnBlock texts, TTest test, ReadOnlySpan<ulong> wanted, BlockScratch scratch, MapMemo? memo) where TTest : struct, ITest =>
        MapKernel.Run(texts, StorageType.Views, new EachTest<TTest>(test), scratch, out _, memo, wanted);

    // What asks for the row it is at has other operands of that row: the block is flat already, and is computed row by row whatever it was.
    private static ColumnBlock PartsByRow<TPart>(in ColumnBlock flat, TPart part, BlockScratch scratch) where TPart : struct, IPart
    {
        ulong* none = null;
        return new EachPart<TPart>(part).Of(flat, flat.Valid, scratch, null, ref none);
    }

    private static ColumnBlock RewrittenByRow<TRewrite>(in ColumnBlock flat, TRewrite rewrite, ulong* rows, BlockScratch scratch, TextRoom? room) where TRewrite : struct, IRewrite
    {
        ulong* none = null;
        return new EachMade<Rewriting<TRewrite>>(new(rewrite)).Of(flat, rows, scratch, room, ref none);
    }
}
