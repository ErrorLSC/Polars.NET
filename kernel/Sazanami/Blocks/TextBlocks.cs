using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.Intrinsics;
using System.Text;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>Kernels over blocks of strings, held as views.</summary>
internal static unsafe class TextBlocks
{
    /// <summary>
    /// Of each string the <paramref name="count"/> characters (code points) after the first <paramref name="start"/>, or
    /// those there are: views of the same buffers, no byte is copied beside them.
    /// </summary>
    public static ColumnBlock Substring(in ColumnBlock texts, long start, long count, BlockScratch scratch)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        ColumnBlock result = flat;
        UInt128* target = scratch.RentPointer<UInt128>(flat.Length);
        result.Values = target;
        for (int row = 0; row < flat.Length; row++)
        {
            if (flat.Valid != null && (flat.Valid[row >> 6] >> (row & 63) & 1) == 0)
            {
                target[row] = default;
                continue;
            }
            ReadOnlySpan<byte> text = flat.Bytes(row);
            int from = Skip(text, start), length = Skip(text[from..], count);
            int* view = (int*)(target + row), whole = (int*)((UInt128*)flat.Values + row);
            view[0] = length;
            if (length > BytesTests.MaxInline)
            {
                view[1] = Unsafe.ReadUnaligned<int>(in text[from]);
                view[2] = whole[2];
                view[3] = whole[3] + from;
                continue;
            }
            (view[1], view[2], view[3]) = (0, 0, 0);
            text.Slice(from, length).CopyTo(new(view + 1, BytesTests.MaxInline));
        }
        return result;
    }

    /// <summary>
    /// The strings of <paramref name="pieces"/> of <paramref name="rows"/> rows one behind another, a null one as an empty one: no
    /// row is null. With <paramref name="room"/> long ones lie there, else in the scratch.
    /// </summary>
    public static ColumnBlock Concat(ReadOnlySpan<ColumnBlock> pieces, int rows, BlockScratch scratch, TextRoom? room = null)
    {
        bool constant = true;
        foreach (ref readonly ColumnBlock piece in pieces) constant &= piece.Encoding == BlockEncoding.Constant;
        int length = constant ? 1 : rows;
        Span<ColumnBlock> flat = scratch.Rent<ColumnBlock>(pieces.Length);
        long* sizes = scratch.RentPointer<long>(length);
        new Span<long>(sizes, length).Clear();
        for (int p = 0; p < pieces.Length; p++)
        {
            ColumnBlock piece = pieces[p];
            bool same = piece.Encoding == BlockEncoding.Constant;
            if (same) piece.Length = 1;
            piece = flat[p] = BlockKernels.Flatten(piece, StorageType.Views, scratch);
            int* views = (int*)piece.Values;
            if (same)
            {
                int size = IsValid(piece, 0) ? views[0] : 0;
                for (int row = 0; row < length; row++) sizes[row] += size;
            }
            else if (piece.Valid == null) for (int row = 0; row < length; row++) sizes[row] += views[(long)row * 4];
            else for (int row = 0; row < length; row++) sizes[row] += IsValid(piece, row) ? views[(long)row * 4] : 0;
        }
        long total = 0;
        for (int row = 0; row < length; row++) total += sizes[row] > BytesTests.MaxInline ? sizes[row] : 0;
        if (constant || total == 0) room = null;
        ColumnBlock result = Written(length, total, scratch, room, out int used);
        byte* bytes = result.Buffers->Pointer;
        UInt128* target = (UInt128*)result.Values;
        for (int row = 0; row < length; row++)
        {
            int size = (int)sizes[row];
            target[row] = default;
            byte* to = size <= BytesTests.MaxInline ? (byte*)(target + row) + 4 : bytes + used;
            foreach (ref readonly ColumnBlock piece in flat)
            {
                int at = piece.Length == 1 ? 0 : row;
                if (!IsValid(piece, at)) continue;
                byte* view = (byte*)piece.Values + (long)at * 16;
                int part = *(int*)view;
                // A short one with the zeros behind it, whatever its length: there is room for them, and what comes next is written over them.
                if (part <= BytesTests.MaxInline)
                {
                    Unsafe.WriteUnaligned(to, *(ulong*)(view + 4));
                    Unsafe.WriteUnaligned(to + 8, *(uint*)(view + 12));
                }
                else piece.Bytes(at).CopyTo(new(to, part));
                to += part;
            }
            if (size <= BytesTests.MaxInline) *(int*)(target + row) = size;
            else SetLong((int*)(target + row), bytes, ref used, size);
        }
        if (room is not null) *result.Buffers = room.End(used);
        return constant ? Constant(result, rows) : result;
    }

    /// <summary>
    /// Each string in upper case, or in <paramref name="lower"/> case, as .NET's invariant culture has it: a character for a character. Bytes that are not UTF-8 stay. With
    /// <paramref name="room"/> long ones lie there, else in the scratch.
    /// </summary>
    public static ColumnBlock Cased(in ColumnBlock texts, bool lower, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock given = texts;
        if (texts.Encoding == BlockEncoding.Constant)
        {
            given.Length = 1;
            return Constant(Flat(given, lower, scratch, null), texts.Length);
        }
        if (texts.Encoding != BlockEncoding.Dictionary || texts.Entries->Length > texts.Length) return Flat(given, lower, scratch, room);
        // Each entry once. The rows are given flat: a dictionary of other entries would want a number of its own for every block.
        given.Entries = scratch.RentPointer<ColumnBlock>(1);
        *given.Entries = Flat(*texts.Entries, lower, scratch, room);
        return BlockKernels.Flatten(given, StorageType.Views, scratch);
    }

    private static ColumnBlock Flat(in ColumnBlock texts, bool lower, BlockScratch scratch, TextRoom? shared)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        long total = 0;
        for (int row = 0; row < flat.Length; row++) total += IsValid(flat, row) ? ((int*)flat.Values)[(long)row * 4] : 0;
        ColumnBlock result = Written(flat.Length, total + total / 2, scratch, shared, out int used); // of two bytes a character may become one of three
        result.Valid = flat.Valid;
        int room = (int)result.Buffers->Length;
        byte* bytes = result.Buffers->Pointer;
        UInt128* target = (UInt128*)result.Values;
        Vector128<byte> first = Vector128.Create(lower ? (byte)'A' : (byte)'a'), last = Vector128.Create((byte)25), bit = Vector128.Create((byte)0x20);
        for (int row = 0; row < flat.Length; row++)
        {
            target[row] = default;
            if (!IsValid(flat, row)) continue;
            int length = ((int*)flat.Values)[(long)row * 4];
            if (length <= BytesTests.MaxInline)
            {
                // The length before them is no letter, nor are the zeros behind them.
                Vector128<byte> view = Vector128.Load((byte*)((UInt128*)flat.Values + row));
                if (view.ExtractMostSignificantBits() == 0)
                {
                    (view ^ (Vector128.LessThanOrEqual(view - first, last) & bit)).Store((byte*)(target + row));
                    continue;
                }
            }
            ReadOnlySpan<byte> text = flat.Bytes(row);
            Span<byte> to = new(bytes + used, room - used);
            if ((lower ? Ascii.ToLower(text, to, out int written) : Ascii.ToUpper(text, to, out written)) != OperationStatus.Done) written = Characters(text, to, written, lower);
            if (written > BytesTests.MaxInline)
            {
                SetLong((int*)(target + row), bytes, ref used, written);
                continue;
            }
            to[..written].CopyTo(new((byte*)(target + row) + 4, written));
            *(int*)(target + row) = written;
        }
        if (shared is not null) *result.Buffers = shared.End(used);
        return result;
    }

    // The characters from `at` on, up to which there are as many bytes in both.
    private static int Characters(ReadOnlySpan<byte> text, Span<byte> to, int at, bool lower)
    {
        int written = at;
        while (at < text.Length)
        {
            if (Rune.DecodeFromUtf8(text[at..], out Rune character, out int read) == OperationStatus.Done)
                written += (lower ? Rune.ToLowerInvariant(character) : Rune.ToUpperInvariant(character)).EncodeToUtf8(to[written..]);
            else
            {
                text.Slice(at, read).CopyTo(to[written..]);
                written += read;
            }
            at += read;
        }
        return written;
    }

    /// <summary>
    /// Views to be written, over one buffer with <paramref name="bytes"/> bytes to write from <paramref name="start"/> on, in <paramref name="room"/> or the scratch; behind both there is room for a short string more.
    /// </summary>
    private static ColumnBlock Written(int rows, long bytes, BlockScratch scratch, TextRoom? room, out int start)
    {
        if (bytes > int.MaxValue - BytesTests.MaxInline) throw new NotSupportedException($"{bytes} bytes of strings made of {rows} rows are more than a block holds (2 GB).");
        ColumnBlock result = ColumnBlock.Flat(StorageType.Views, scratch.RentPointer<UInt128>(rows + 1), null, rows);
        result.Buffers = scratch.RentPointer<BytesBuffer>(1);
        byte* memory;
        start = 0;
        if (room is null) memory = scratch.RentPointer<byte>((int)bytes + BytesTests.MaxInline);
        else room.Begin((int)bytes + BytesTests.MaxInline, out memory, out start);
        *result.Buffers = new(memory, start + bytes);
        result.BufferCount = 1;
        return result;
    }

    // The view of `length` bytes at `used` in the one buffer, which end what is used of it.
    private static void SetLong(int* view, byte* bytes, ref int used, int length)
    {
        view[0] = length;
        view[1] = Unsafe.ReadUnaligned<int>(bytes + used);
        view[2] = 0;
        view[3] = used;
        used += length;
    }

    private static ColumnBlock Constant(ColumnBlock one, int rows)
    {
        one.Encoding = BlockEncoding.Constant;
        one.Length = rows;
        return one;
    }

    private static bool IsValid(in ColumnBlock block, int row) => block.Valid == null || (block.Valid[row >> 6] >> (row & 63) & 1) != 0;

    /// <summary>The bytes of the first <paramref name="count"/> characters of <paramref name="text"/> (UTF-8), or of all there are.</summary>
    private static int Skip(ReadOnlySpan<byte> text, long count)
    {
        if (count >= text.Length) return text.Length; // a character is a byte or more
        int at = 0, left = (int)count;
        // Characters of one byte, 16 at a time.
        while (left >= Vector128<byte>.Count && text.Length - at >= Vector128<byte>.Count && Vector128.Create(text[at..]).ExtractMostSignificantBits() == 0)
        {
            at += Vector128<byte>.Count;
            left -= Vector128<byte>.Count;
        }
        for (; left > 0 && at < text.Length; left--)
        {
            for (at++; at < text.Length && (text[at] & 0xC0) == 0x80; at++) ;
        }
        return at;
    }
}
