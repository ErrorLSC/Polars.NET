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
        // The pieces there is something to write of: one that is null or empty for every row is none.
        bool constant = true, nulls = false;
        Piece* parts = scratch.RentPointer<Piece>(pieces.Length);
        int count = 0;
        ColumnBlock last = default;
        foreach (ref readonly ColumnBlock piece in pieces)
        {
            ColumnBlock given = piece;
            bool same = piece.Encoding == BlockEncoding.Constant;
            if (same) given.Length = 1;
            ColumnBlock flat = BlockKernels.Flatten(given, StorageType.Views, scratch);
            if (same && (!IsValid(flat, 0) || *(int*)flat.Values == 0)) continue;
            constant &= same;
            nulls |= !same && flat.Valid != null;
            last = flat;
            last.Valid = same ? null : flat.Valid; // one for every row is valid here
            parts[count++] = new(flat, same);
        }
        int length = constant ? 1 : rows;
        if (count == 1 && !nulls) return constant ? Constant(last, rows) : last; // as it is, in the memory it has
        ColumnBlock result = ColumnBlock.Flat(StorageType.Views, scratch.RentPointer<UInt128>(length + 1), null, length);
        LongOnes written = new(parts, count, length, scratch, constant ? null : room);
        UInt128* target = (UInt128*)result.Values;
        // A loop of its own for two pieces without a null row, by which of them is the same for every row: what does not change from row to row is known where the loop is compiled.
        // The pieces are looked at only where there are two.
        int end = count == 2 && !nulls && (parts[0].Step | parts[1].Step) != 0
            ? (parts[0].Step != 0, parts[1].Step != 0) switch
            {
                (true, true) => Two<Each, Each>(parts[0], parts[1], length, target, ref written),
                (false, true) => Two<Same, Each>(parts[0], parts[1], length, target, ref written),
                _ => Two<Each, Same>(parts[0], parts[1], length, target, ref written),
            }
            : Any(parts, count, length, target, (byte**)scratch.RentPointer<nint>(count), ref written);
        if (written.Bytes != null)
        {
            result.Buffers = scratch.RentPointer<BytesBuffer>(1);
            *result.Buffers = written.Room is null ? new(written.Bytes, end) : written.Room.End(end);
            result.BufferCount = 1;
        }
        return constant ? Constant(result, rows) : result;
    }

    /// <summary>The bytes <see cref="Concat"/> may write behind the last string: a short piece is written with the zeros behind it (12 bytes), a long one in whole vectors.</summary>
    private const int Slack = 16;

    /// <summary>The views of a piece of <see cref="Concat"/>: row <c>i</c>'s lies <c>i * Step</c> bytes behind the first, the one of a piece that is the same for every row in its place.</summary>
    private readonly struct Piece(in ColumnBlock flat, bool same)
    {
        public readonly byte* Views = (byte*)flat.Values;
        public readonly nint Step = same ? 0 : sizeof(UInt128);
        public readonly ulong* Valid = same ? null : flat.Valid;
        public readonly BytesBuffer* Buffers = flat.Buffers;
        public readonly int BufferCount = flat.BufferCount;

        /// <summary>
        /// The bytes of a long string (more than 12) with the view <paramref name="view"/>, checked against its buffer, to <paramref name="to"/>: whole vectors of them, so up to
        /// <see cref="Slack"/> - 1 bytes more are written behind them. They are read that far only where the buffer goes on.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void CopyLong(byte* view, byte* to, uint length)
        {
            uint buffer = ((uint*)view)[2], offset = ((uint*)view)[3];
            if (buffer >= (uint)BufferCount) throw NoBuffer((int)buffer, BufferCount);
            BytesBuffer* data = Buffers + buffer;
            if ((ulong)offset + length + (Slack - 1) > (ulong)data->Length)
            {
                AtTheEnd(data, offset, length, to);
                return;
            }
            byte* from = data->Pointer + offset;
            nuint at = 0;
            do
            {
                Vector128.Load(from + at).Store(to + at);
                at += (nuint)Vector128<byte>.Count;
            }
            while (at < length);
        }

        // One of the last strings of its buffer, or one that is not within it.
        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void AtTheEnd(BytesBuffer* data, uint offset, uint length, byte* to) => data->Slice((int)offset, (int)length).CopyTo(new(to, (int)length));

        private static InvalidDataException NoBuffer(int buffer, int count) => new($"A view points into data buffer {buffer} of {count}.");
    }

    /// <summary>
    /// Where the long strings of <see cref="Concat"/> go: memory taken at the first row that has one, for at most the bytes of all pieces from that row on (those of rows with short
    /// strings among them: nobody adds up each row before it is written). Rows without a long one take none.
    /// </summary>
    private struct LongOnes(Piece* pieces, int count, int rows, BlockScratch scratch, TextRoom? room)
    {
        public readonly TextRoom? Room => room;

        /// <summary>The memory, null while no row has asked.</summary>
        public byte* Bytes;

        /// <summary>The place in <see cref="Bytes"/> of the first byte to write.</summary>
        public int Start;

        public byte* Begin(int row)
        {
            ulong bound = 0;
            for (int p = 0; p < count; p++)
            {
                Piece piece = pieces[p];
                if (piece.Step == 0) bound += (ulong)*(uint*)piece.Views * (uint)(rows - row);
                else if (piece.Valid == null) for (int r = row; r < rows; r++) bound += *(uint*)(piece.Views + (nint)r * sizeof(UInt128));
                else for (int r = row; r < rows; r++) bound += *(uint*)(piece.Views + (nint)r * sizeof(UInt128)) & (0 - (uint)(piece.Valid[r >> 6] >> (r & 63) & 1)); // without a branch: which rows are null is anything
            }
            if (bound > int.MaxValue - Slack) throw new NotSupportedException($"Up to {bound} bytes of strings made of {rows - row} rows are more than a block holds (2 GB).");
            int bytes = (int)bound + Slack;
            if (room is null) Bytes = scratch.RentPointer<byte>(bytes);
            else room.Begin(bytes, out Bytes, out Start);
            return Bytes;
        }
    }

    /// <summary>Where the view of a row lies behind the first, as a type: a loop is compiled for each.</summary>
    private interface IRows
    {
        /// <summary>The place of the view of the row whose view of a column lies <paramref name="at"/> bytes behind the first.</summary>
        static abstract nint Of(nint at);
    }

    /// <summary>A view for each row.</summary>
    private readonly struct Each : IRows
    {
        public static nint Of(nint at) => at;
    }

    /// <summary>One view for every row.</summary>
    private readonly struct Same : IRows
    {
        public static nint Of(nint at) => 0;
    }

    // Two pieces without a null row. Rows are counted by the bytes of their views: one number finds the views of both and the one written.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int Two<TFirst, TSecond>(in Piece a, in Piece b, int rows, UInt128* target, ref LongOnes written)
        where TFirst : struct, IRows
        where TSecond : struct, IRows
    {
        byte* bytes = null, firsts = a.Views, seconds = b.Views, views = (byte*)target;
        uint used = 0;
        for (nint at = 0, end = (nint)rows * sizeof(UInt128); at < end; at += sizeof(UInt128))
        {
            byte* first = firsts + TFirst.Of(at), second = seconds + TSecond.Of(at);
            uint head = *(uint*)first, tail = *(uint*)second;
            ulong size = (ulong)head + tail;
            if (size <= BytesTests.MaxInline)
            {
                // The first with its zeros and the length of both; the second behind it with its own, which reach into the next view: that is written after them.
                Vector128.Load(first).AsUInt32().WithElement(0, (uint)size).Store((uint*)(views + at));
                Unsafe.WriteUnaligned(views + at + 4 + head, *(ulong*)(second + 4));
                Unsafe.WriteUnaligned(views + at + 12 + head, *(uint*)(second + 12));
                continue;
            }
            if (bytes == null)
            {
                bytes = written.Begin((int)(at / sizeof(UInt128)));
                used = (uint)written.Start;
            }
            byte* to = bytes + used;
            if (head <= BytesTests.MaxInline)
            {
                Unsafe.WriteUnaligned(to, *(ulong*)(first + 4));
                Unsafe.WriteUnaligned(to + 8, *(uint*)(first + 12));
            }
            else a.CopyLong(first, to, head);
            to += head;
            if (tail <= BytesTests.MaxInline)
            {
                Unsafe.WriteUnaligned(to, *(ulong*)(second + 4));
                Unsafe.WriteUnaligned(to + 8, *(uint*)(second + 12));
            }
            else b.CopyLong(second, to, tail);
            // The view from registers: its first four bytes are those of the first piece, with those of the second behind where it has fewer.
            uint start = ((uint*)first)[1];
            if (head < 4) start |= ((uint*)second)[1] << (int)(head * 8);
            *(ulong*)(views + at) = size | (ulong)start << 32;
            *(ulong*)(views + at + 8) = (ulong)used << 32;
            used += (uint)size;
        }
        return (int)used;
    }

    // Any pieces, with rows that are null: the piece of such a row is an empty string, taken without a branch (which rows are null is anything). `chosen` has room for a view of each piece.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int Any(Piece* pieces, int count, int rows, UInt128* target, byte** chosen, ref LongOnes written)
    {
        byte* bytes = null;
        uint used = 0;
        UInt128 nothing = default;
        byte* none = (byte*)&nothing;
        for (int row = 0; row < rows; row++)
        {
            ulong size = 0;
            for (int p = 0; p < count; p++)
            {
                Piece* piece = pieces + p;
                byte* from = piece->Views + row * piece->Step;
                if (piece->Valid != null) from = none + ((from - none) & -(nint)(piece->Valid[row >> 6] >> (row & 63) & 1));
                chosen[p] = from;
                size += *(uint*)from;
            }
            byte* view = (byte*)(target + row), to = view + 4;
            if (size <= BytesTests.MaxInline) target[row] = default;
            else
            {
                if (bytes == null)
                {
                    bytes = written.Begin(row);
                    used = (uint)written.Start;
                }
                to = bytes + used;
            }
            ulong start = 0, got = 0; // the first four bytes, and how many of them there are
            for (int p = 0; p < count; p++)
            {
                byte* from = chosen[p];
                uint part = *(uint*)from;
                if (got < 4)
                {
                    start |= (ulong)((uint*)from)[1] << (int)(got * 8);
                    got += part;
                }
                // A short one with the zeros behind it, whatever its length: there is room for them, and what comes next is written over them.
                if (part <= BytesTests.MaxInline)
                {
                    Unsafe.WriteUnaligned(to, *(ulong*)(from + 4));
                    Unsafe.WriteUnaligned(to + 8, *(uint*)(from + 12));
                }
                else pieces[p].CopyLong(from, to, part);
                to += part;
            }
            if (size <= BytesTests.MaxInline)
            {
                *(uint*)view = (uint)size;
                continue;
            }
            ((ulong*)view)[0] = size | (ulong)(uint)start << 32;
            ((ulong*)view)[1] = (ulong)used << 32;
            used += (uint)size;
        }
        return (int)used;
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
