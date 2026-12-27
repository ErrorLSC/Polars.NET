using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.Intrinsics;
using System.Globalization;
using System.Text;
using System.Text.Unicode;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

/// <summary>The case strings are put in.</summary>
internal enum TextCase : byte
{
    Upper,
    Lower,

    /// <summary>That of <see cref="StringComparison.OrdinalIgnoreCase"/>: two strings are equal without case where they are equal in it.</summary>
    Folded,
}

/// <summary>Kernels over blocks of strings, held as views.</summary>
internal static unsafe partial class TextBlocks
{
    /// <summary>
    /// Of each string the <paramref name="count"/> characters (code points) after the first <paramref name="start"/>, or
    /// those there are: views of the same buffers, no byte is copied beside them.
    /// </summary>
    public static ColumnBlock Substring(in ColumnBlock texts, long start, long count, BlockScratch scratch)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        return Parts(texts, new CharacterRange(start, count), scratch);
    }

    /// <summary>
    /// Each string without the characters of <paramref name="characters"/> at its start (<paramref name="atStart"/>),
    /// at its end (<paramref name="atEnd"/>) or both: views of the same buffers.
    /// </summary>
    public static ColumnBlock Stripped(in ColumnBlock texts, StripSet characters, bool atStart, bool atEnd, BlockScratch scratch) =>
        characters.Bytes is { } bytes ? Parts(texts, new AsciiStrip(bytes, atStart, atEnd), scratch) : Parts(texts, new Strip(characters.Runes, atStart, atEnd), scratch);

    /// <summary>The characters <see cref="Stripped"/> takes away: those of <paramref name="characters"/>, or white space as Unicode has it (null).</summary>
    public sealed class StripSet(string? characters)
    {
        /// <summary>Characters of one byte each, or null when one of them is longer.</summary>
        public SearchValues<byte>? Bytes { get; } = characters is not null && Ascii.IsValid(characters) ? SearchValues.Create(Encoding.UTF8.GetBytes(characters)) : null;

        public Rune[]? Runes { get; } = characters is null ? null : [.. characters.EnumerateRunes()];
    }

    /// <summary>
    /// Of each string the <paramref name="number"/>-th part (from 1) of those that <paramref name="separator"/> (some
    /// bytes, not none) lies between, the empty one where it has fewer: views of the same buffers.
    /// </summary>
    public static ColumnBlock SplitParts(in ColumnBlock texts, ReadOnlyMemory<byte> separator, long number, BlockScratch scratch)
    {
        if (separator.IsEmpty) throw new ArgumentException("No separator.", nameof(separator));
        ArgumentOutOfRangeException.ThrowIfLessThan(number, 1);
        return Parts(texts, new SplitPart(separator, number), scratch);
    }

    /// <summary>
    /// Where the first <paramref name="search"/> (some bytes) of each string starts, counted in characters (code
    /// points) from 1: 0 where it has none, 1 for no bytes. As Int64.
    /// </summary>
    public static ColumnBlock Positions(in ColumnBlock texts, ReadOnlyMemory<byte> search, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        long* places = scratch.RentPointer<long>(flat.Length); // every row is written
        ReadOnlySpan<byte> wanted = search.Span;
        for (int row = 0; row < flat.Length; row++)
        {
            places[row] = 0;
            if (!IsValid(flat, row)) continue;
            ReadOnlySpan<byte> text = flat.Bytes(row);
            int at = text.IndexOf(wanted);
            if (at >= 0) places[row] = Utf8Text.CodePoints(text[..at]) + 1;
        }
        return ColumnBlock.Flat(StorageType.Int64, places, flat.Valid, flat.Length);
    }

    private readonly struct SplitPart(ReadOnlyMemory<byte> separator, long number) : IPart
    {
        public (int From, int Length) Of(ReadOnlySpan<byte> text, int row)
        {
            ReadOnlySpan<byte> between = separator.Span;
            int from = 0;
            for (long part = 1; ; part++)
            {
                int end = text[from..].IndexOf(between);
                if (part == number) return (from, end < 0 ? text.Length - from : end);
                if (end < 0) return (0, 0);
                from += end + between.Length;
            }
        }
    }

    /// <summary>A part of a string: where it starts and how many bytes it has.</summary>
    private interface IPart
    {
        (int From, int Length) Of(ReadOnlySpan<byte> text, int row);
    }

    private readonly struct CharacterRange(long start, long count) : IPart
    {
        public (int From, int Length) Of(ReadOnlySpan<byte> text, int row)
        {
            int from = Skip(text, start);
            return (from, Skip(text[from..], count));
        }
    }

    // Characters of one byte each: no byte of a longer character is one of them.
    private readonly struct AsciiStrip(SearchValues<byte> characters, bool atStart, bool atEnd) : IPart
    {
        public (int From, int Length) Of(ReadOnlySpan<byte> text, int row)
        {
            int from = atStart ? text.IndexOfAnyExcept(characters) : 0;
            if (from < 0) return (0, 0);
            return (from, atEnd ? text[from..].LastIndexOfAnyExcept(characters) + 1 : text.Length - from);
        }
    }

    private readonly struct Strip(Rune[]? characters, bool atStart, bool atEnd) : IPart
    {
        public (int From, int Length) Of(ReadOnlySpan<byte> text, int row)
        {
            int from = 0, end = text.Length;
            while (atStart && from < end && Rune.DecodeFromUtf8(text[from..end], out Rune first, out int read) == OperationStatus.Done && Has(first)) from += read;
            while (atEnd && from < end && Rune.DecodeLastFromUtf8(text[from..end], out Rune last, out int read) == OperationStatus.Done && Has(last)) end -= read;
            return (from, end - from);
        }

        private bool Has(Rune character) => characters is null ? Rune.IsWhiteSpace(character) : Array.IndexOf(characters, character) >= 0;
    }

    private static ColumnBlock Parts<TPart>(in ColumnBlock texts, TPart part, BlockScratch scratch) where TPart : struct, IPart
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        ColumnBlock result = flat;
        UInt128* target = scratch.RentPointer<UInt128>(flat.Length); // every view is written
        result.Values = target;
        for (int row = 0; row < flat.Length; row++)
        {
            if (flat.Valid != null && (flat.Valid[row >> 6] >> (row & 63) & 1) == 0)
            {
                target[row] = default;
                continue;
            }
            var (from, length) = part.Of(flat.Bytes(row), row);
            SetPart(target + row, flat, row, from, length);
        }
        return result;
    }

    // The view of some bytes of a string among flat ones, over the same buffers.
    private static void SetPart(UInt128* target, in ColumnBlock flat, int row, int from, int length)
    {
        ReadOnlySpan<byte> text = flat.Bytes(row);
        int* view = (int*)target, whole = (int*)((UInt128*)flat.Values + row);
        view[0] = length;
        if (length > BytesTests.MaxInline)
        {
            view[1] = Unsafe.ReadUnaligned<int>(in text[from]);
            view[2] = whole[2];
            view[3] = whole[3] + from;
            return;
        }
        (view[1], view[2], view[3]) = (0, 0, 0);
        text.Slice(from, length).CopyTo(new(view + 1, BytesTests.MaxInline));
    }

    /// <summary>The characters (code points) of each string, or its bytes, as UInt32.</summary>
    public static ColumnBlock Lengths(in ColumnBlock texts, bool bytes, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        uint* lengths = scratch.RentPointer<uint>(flat.Length); // every row is written
        for (int row = 0; row < flat.Length; row++)
        {
            int length = ((int*)flat.Values)[(long)row * 4];
            if (bytes || length > BytesTests.MaxInline)
            {
                lengths[row] = !IsValid(flat, row) ? 0 : bytes ? (uint)length : (uint)Utf8Text.CodePoints(flat.Bytes(row));
                continue;
            }
            // The bytes of a short one are in its view, zeros behind them: those that continue a character counted at once. (A null's view may be anything: its length is not read.)
            ulong* view = (ulong*)flat.Values + 2L * row;
            lengths[row] = (uint)(length - Utf8Text.Continuing(view[0] >> 32) - Utf8Text.Continuing(view[1]));
        }
        return ColumnBlock.Flat(StorageType.UInt32, lengths, flat.Valid, flat.Length);
    }

    /// <summary>
    /// Each string with every <paramref name="search"/> (some bytes, taken as they are: no pattern) replaced by
    /// <paramref name="replacement"/>, from its start on. With <paramref name="room"/> long ones lie there, else in the scratch.
    /// </summary>
    public static ColumnBlock Replaced(in ColumnBlock texts, ReadOnlyMemory<byte> search, ReadOnlyMemory<byte> replacement, BlockScratch scratch, TextRoom? room = null)
    {
        if (search.IsEmpty) throw new ArgumentException("Nothing to search for.", nameof(search));
        return EachRewritten(texts, new Replace(search, replacement), scratch, room);
    }

    /// <summary>
    /// Each string with its characters in the opposite order: the characters a reader sees (grapheme clusters, as
    /// <see cref="StringInfo"/> has them: a letter stays with its accents). The units of bytes that are not UTF-8 are turned around as they come.
    /// </summary>
    public static ColumnBlock Reversed(in ColumnBlock texts, BlockScratch scratch, TextRoom? room = null) => EachRewritten(texts, new Reverse(), scratch, room);

    /// <summary>
    /// Each string of fewer than <paramref name="length"/> characters (code points) with <paramref name="pad"/> (one
    /// character) before it (<paramref name="atStart"/>) or behind it as often as it takes to have so many; a longer one as it is.
    /// </summary>
    public static ColumnBlock Padded(in ColumnBlock texts, int length, Rune pad, bool atStart, BlockScratch scratch, TextRoom? room = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        return EachRewritten(texts, new Pad(length, pad, atStart), scratch, room);
    }

    /// <summary>A string made of another, that of a row.</summary>
    private interface IRewrite
    {
        /// <summary>The most bytes what <paramref name="text"/> becomes has: no more than it takes, where that is far from the text's own (the room for a block is the sum).</summary>
        int Most(ReadOnlySpan<byte> text, int row);

        /// <summary>Writes what <paramref name="text"/> becomes to the start of <paramref name="to"/>: the bytes written.</summary>
        int Write(ReadOnlySpan<byte> text, Span<byte> to, int row);
    }

    private readonly struct Replace(ReadOnlyMemory<byte> search, ReadOnlyMemory<byte> replacement) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => Most(text, search.Span, replacement.Span);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => Write(text, to, search.Span, replacement.Span);

        public static int Most(ReadOnlySpan<byte> text, ReadOnlySpan<byte> wanted, ReadOnlySpan<byte> put)
        {
            if (put.Length <= wanted.Length) return text.Length;
            // Longer for every occurrence: counted, for a text without one takes no more room than it has.
            return checked(text.Length + (put.Length - wanted.Length) * text.Count(wanted));
        }

        public static int Write(ReadOnlySpan<byte> text, Span<byte> to, ReadOnlySpan<byte> wanted, ReadOnlySpan<byte> put)
        {
            int written = 0;
            while (true)
            {
                int at = text.IndexOf(wanted);
                if (at < 0) break;
                text[..at].CopyTo(to[written..]);
                put.CopyTo(to[(written + at)..]);
                written += at + put.Length;
                text = text[(at + wanted.Length)..];
            }
            text.CopyTo(to[written..]);
            return written + text.Length;
        }
    }

    private readonly struct Reverse : IRewrite
    {
        /// <summary>The UTF-16 units taken from the stack.</summary>
        private const int OnStack = 256;

        public int Most(ReadOnlySpan<byte> text, int row) => text.Length;

        [SkipLocalsInit] // the units are written before they are read
        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            if (Ascii.IsValid(text))
            {
                text.CopyTo(to);
                to[..text.Length].Reverse();
                return text.Length;
            }
            char* memory = null;
            // 512 bytes: a string is seldom longer, and its units are no more than its bytes.
            Span<char> units = text.Length <= OnStack ? stackalloc char[OnStack] : new(memory = (char*)NativeMemoryPool.Alloc(2L * text.Length), text.Length);
            try
            {
                if (Utf8.ToUtf16(text, units, out _, out int count, replaceInvalidSequences: false) != OperationStatus.Done)
                {
                    Units(text, to);
                    return text.Length;
                }
                ReadOnlySpan<char> left = units[..count];
                int at = 0;
                while (!left.IsEmpty)
                {
                    int element = StringInfo.GetNextTextElementLength(left);
                    int bytes = Encoding.UTF8.GetByteCount(left[..element]);
                    text.Slice(at, bytes).CopyTo(to[(text.Length - at - bytes)..]);
                    at += bytes;
                    left = left[element..];
                }
                return text.Length;
            }
            finally
            {
                if (memory != null) NativeMemoryPool.Free(memory);
            }
        }

        // A byte with the continuation bytes behind it is a unit.
        private static void Units(ReadOnlySpan<byte> text, Span<byte> to)
        {
            for (int at = 0; at < text.Length;)
            {
                int end = at + 1;
                while (end < text.Length && (text[end] & 0xC0) == 0x80) end++;
                text[at..end].CopyTo(to[(text.Length - end)..]);
                at = end;
            }
        }
    }

    private readonly struct Pad(int length, Rune pad, bool atStart) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => checked(text.Length + Missing(text) * pad.Utf8SequenceLength);

        // A character has 4 bytes at most: a string of so many bytes is long enough.
        private int Missing(ReadOnlySpan<byte> text) => text.Length >= 4L * length ? 0 : Math.Max(0, length - Utf8Text.CodePoints(text));

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            int missing = Missing(text);
            int written = 0;
            if (!atStart)
            {
                text.CopyTo(to);
                written = text.Length;
            }
            for (int i = 0; i < missing; i++) written += pad.EncodeToUtf8(to[written..]);
            if (atStart)
            {
                text.CopyTo(to[written..]);
                written += text.Length;
            }
            return written;
        }
    }

    /// <summary>Each string rewritten: a constant once, the entries of a dictionary with fewer entries than rows once each.</summary>
    private static ColumnBlock EachRewritten<TRewrite>(in ColumnBlock texts, TRewrite rewrite, BlockScratch scratch, TextRoom? room) where TRewrite : struct, IRewrite
    {
        ColumnBlock given = texts;
        if (texts.Encoding == BlockEncoding.Constant)
        {
            given.Length = 1;
            return Constant(Rewritten(given, rewrite, scratch, null), texts.Length);
        }
        if (texts.Encoding != BlockEncoding.Dictionary || texts.Entries->Length > texts.Length) return Rewritten(given, rewrite, scratch, room);
        given.Entries = scratch.RentPointer<ColumnBlock>(1);
        *given.Entries = Rewritten(*texts.Entries, rewrite, scratch, room);
        return BlockKernels.Flatten(given, StorageType.Views, scratch);
    }

    private static ColumnBlock Rewritten<TRewrite>(in ColumnBlock texts, TRewrite rewrite, BlockScratch scratch, TextRoom? shared) where TRewrite : struct, IRewrite
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        long total = 0;
        for (int row = 0; row < flat.Length; row++) total += IsValid(flat, row) ? rewrite.Most(flat.Bytes(row), row) : 0;
        ColumnBlock result = Written(flat.Length, total, scratch, shared, out int used);
        result.Valid = flat.Valid;
        int room = (int)result.Buffers->Length;
        byte* bytes = result.Buffers->Pointer;
        UInt128* target = (UInt128*)result.Values;
        for (int row = 0; row < flat.Length; row++)
        {
            target[row] = default;
            if (!IsValid(flat, row)) continue;
            Span<byte> to = new(bytes + used, room - used);
            int written = rewrite.Write(flat.Bytes(row), to, row);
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
    public static ColumnBlock Cased(in ColumnBlock texts, bool lower, BlockScratch scratch, TextRoom? room = null) => Cased(texts, lower ? TextCase.Lower : TextCase.Upper, scratch, room);

    /// <summary>The same, or each character as .NET's comparison without case takes it (<see cref="TextCase.Folded"/>).</summary>
    public static ColumnBlock Cased(in ColumnBlock texts, TextCase to, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock given = texts;
        if (texts.Encoding == BlockEncoding.Constant)
        {
            given.Length = 1;
            return Constant(Flat(given, to, scratch, null), texts.Length);
        }
        if (texts.Encoding != BlockEncoding.Dictionary || texts.Entries->Length > texts.Length) return Flat(given, to, scratch, room);
        // Each entry once. The rows are given flat: a dictionary of other entries would want a number of its own for every block.
        given.Entries = scratch.RentPointer<ColumnBlock>(1);
        *given.Entries = Flat(*texts.Entries, to, scratch, room);
        return BlockKernels.Flatten(given, StorageType.Views, scratch);
    }

    private static ColumnBlock Flat(in ColumnBlock texts, TextCase wanted, BlockScratch scratch, TextRoom? shared)
    {
        bool lower = wanted == TextCase.Lower;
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
            if ((lower ? Ascii.ToLower(text, to, out int written) : Ascii.ToUpper(text, to, out written)) != OperationStatus.Done) written = Characters(text, to, written, wanted);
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
    private static int Characters(ReadOnlySpan<byte> text, Span<byte> to, int at, TextCase wanted)
    {
        int written = at;
        while (at < text.Length)
        {
            if (Rune.DecodeFromUtf8(text[at..], out Rune character, out int read) == OperationStatus.Done)
                written += (wanted == TextCase.Lower ? Rune.ToLowerInvariant(character) : wanted == TextCase.Upper ? Rune.ToUpperInvariant(character) : Folded(character)).EncodeToUtf8(to[written..]);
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
