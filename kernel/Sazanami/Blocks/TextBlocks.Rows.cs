using System.Buffers;
using System.Text;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

/// <summary>What is asked of a string and another that is looked for in it.</summary>
internal enum TextSearch : byte
{
    /// <summary>Where it starts first, in characters (code points) from 1, 0 where it is not there: an Int64.</summary>
    Position,

    /// <summary>Where it starts first, in characters from 0, null where it is not there: an Int64.</summary>
    Find,

    /// <summary>Whether it is there.</summary>
    Contains,

    /// <summary>Whether the string starts with it.</summary>
    StartsWith,

    /// <summary>Whether the string ends with it.</summary>
    EndsWith,
}

// Kernels whose other operands change from row to row; a row is null where one of them is.
internal static unsafe partial class TextBlocks
{
    /// <summary>Each string of <paramref name="search"/> looked for in that of its row (no pattern; the empty one is everywhere, at the start first).</summary>
    public static ColumnBlock Searched(in ColumnBlock texts, in ColumnBlock search, TextSearch what, BlockScratch scratch)
    {
        ColumnBlock flat = Flattened(texts, search.Length, scratch), wanted = Flattened(search, texts.Length, scratch);
        ulong* valid = BlockKernels.ValidInBoth(flat, wanted, scratch);
        int rows = flat.Length;
        if (what is TextSearch.Position or TextSearch.Find)
        {
            long* places = scratch.RentPointer<long>(rows); // every row is written
            ulong* found = null;
            if (what == TextSearch.Find)
            {
                found = scratch.RentPointer<ulong>(Masks.Words(rows)); // set by OR
                new Span<ulong>(found, Masks.Words(rows)).Clear();
            }
            for (int row = 0; row < rows; row++)
            {
                places[row] = 0;
                if (!IsSet(valid, row)) continue;
                ReadOnlySpan<byte> text = flat.Bytes(row);
                int at = text.IndexOf(wanted.Bytes(row));
                if (at < 0) continue;
                places[row] = Utf8Text.CodePoints(text[..at]) + (found == null ? 1 : 0);
                if (found != null) found[row >> 6] |= 1UL << (row & 63);
            }
            return ColumnBlock.Flat(StorageType.Int64, places, found == null ? valid : found, rows);
        }
        ulong* holds = scratch.RentPointer<ulong>(Masks.Words(rows));
        new Span<ulong>(holds, Masks.Words(rows)).Clear(); // set by OR
        for (int row = 0; row < rows; row++)
        {
            if (!IsSet(valid, row)) continue;
            ReadOnlySpan<byte> text = flat.Bytes(row), one = wanted.Bytes(row);
            bool does = what switch
            {
                TextSearch.Contains => text.IndexOf(one) >= 0,
                TextSearch.StartsWith => text.StartsWith(one),
                _ => text.EndsWith(one),
            };
            if (does) holds[row >> 6] |= 1UL << (row & 63);
        }
        return ColumnBlock.Flat(StorageType.Bit, holds, valid, rows);
    }

    /// <summary>
    /// Of each string the characters (code points) from <paramref name="starts"/> on (Int64; below 0: from so many before its end), as many as
    /// <paramref name="counts"/> says (Int64, none where it is below 0; null: all there are): those of the string alone, where the range goes beyond it on
    /// either side. Views of the same buffers.
    /// </summary>
    /// <remarks>With <paramref name="elements"/> characters as a reader sees them are counted (<see cref="TextElements"/>), not code points.</remarks>
    public static ColumnBlock Substring(in ColumnBlock texts, in ColumnBlock starts, ColumnBlock* counts, BlockScratch scratch, bool elements = false)
    {
        ColumnBlock flat = Flattened(texts, starts.Length, scratch), from = BlockKernels.Flatten(starts, StorageType.Int64, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, from, scratch);
        ColumnBlock many = default;
        if (counts != null)
        {
            many = BlockKernels.Flatten(*counts, StorageType.Int64, scratch);
            flat.Valid = BlockKernels.ValidInBoth(flat, many, scratch);
        }
        long* first = (long*)from.Values, length = counts == null ? null : (long*)many.Values;
        return elements ? PartsByRow(flat, new ElementRange(first, length), scratch) : PartsByRow(flat, new RowRange(first, length), scratch);
    }

    private readonly struct ElementRange(long* starts, long* counts) : IPart
    {
        public (int From, int Length) Of(ReadOnlySpan<byte> text, int row)
        {
            long start = starts[row], count = counts == null ? long.MaxValue : Math.Max(0, counts[row]);
            if (start < 0)
            {
                start += TextElements.Count(text);
                // (As in RowRange.)
                if (start < 0)
                {
                    if (count != long.MaxValue) count = Math.Max(0, count + start);
                    start = 0;
                }
            }
            return TextElements.Range(text, start, count);
        }
    }

    /// <summary>How many characters as a reader sees them each string has (<see cref="TextElements"/>), an Int64.</summary>
    public static ColumnBlock ElementCounts(in ColumnBlock texts, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Read<long, ElementCount>(texts, new(), scratch, out _, memo, wanted);

    private readonly struct ElementCount : IRead<long>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out long value)
        {
            value = TextElements.Count(text);
            return true;
        }
    }

    /// <summary>
    /// Each string with the characters (code points) from <paramref name="starts"/> (Int64, from 1) on, so many as <paramref name="counts"/> says (Int64; below 0, or null: as many as
    /// <paramref name="put"/> has), changed to <paramref name="put"/>. What of the range lies before the string or behind it is no part of it.
    /// </summary>
    public static ColumnBlock Overlaid(in ColumnBlock texts, in ColumnBlock put, in ColumnBlock starts, ColumnBlock* counts, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock flat = Flattened(texts, put.Length, scratch), others = Flattened(put, texts.Length, scratch), from = BlockKernels.Flatten(starts, StorageType.Int64, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, others, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, from, scratch);
        long* many = null;
        if (counts != null)
        {
            ColumnBlock lengths = BlockKernels.Flatten(*counts, StorageType.Int64, scratch);
            flat.Valid = BlockKernels.ValidInBoth(flat, lengths, scratch);
            many = (long*)lengths.Values;
        }
        return RewrittenByRow(flat, new Overlay(others, (long*)from.Values, many), flat.Valid, scratch, room);
    }

    private readonly struct Overlay(ColumnBlock put, long* starts, long* counts) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => checked(text.Length + put.Bytes(row).Length);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            ReadOnlySpan<byte> others = put.Bytes(row);
            long count = counts == null || counts[row] < 0 ? Utf8Text.CodePoints(others) : counts[row];
            Int128 start = (Int128)starts[row] - 1, end = start + count;
            int before = Skip(text, Places(start)), behind = Skip(text, Places(end));
            text[..before].CopyTo(to);
            others.CopyTo(to[before..]);
            text[behind..].CopyTo(to[(before + others.Length)..]);
            return before + others.Length + text.Length - behind;
        }

        private static long Places(Int128 place) => (long)Int128.Clamp(place, 0, long.MaxValue);
    }

    private readonly struct RowRange(long* starts, long* counts) : IPart
    {
        public (int From, int Length) Of(ReadOnlySpan<byte> text, int row)
        {
            long start = starts[row], count = counts == null ? long.MaxValue : Math.Max(0, counts[row]);
            if (start < 0)
            {
                start += Utf8Text.CodePoints(text);
                // The part of the range before the string is no part of it.
                if (start < 0)
                {
                    if (count != long.MaxValue) count = Math.Max(0, count + start);
                    start = 0;
                }
            }
            int from = Skip(text, start);
            return (from, Skip(text[from..], count));
        }
    }

    /// <summary>Each string without the characters of its row's <paramref name="characters"/> at its start, its end or both. Views of the same buffers.</summary>
    public static ColumnBlock StrippedByRow(in ColumnBlock texts, in ColumnBlock characters, bool atStart, bool atEnd, BlockScratch scratch)
    {
        ColumnBlock flat = Flattened(texts, characters.Length, scratch), sets = Flattened(characters, texts.Length, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, sets, scratch);
        return PartsByRow(flat, new StripByRow(sets, atStart, atEnd), scratch);
    }

    private readonly struct StripByRow(ColumnBlock sets, bool atStart, bool atEnd) : IPart
    {
        // (No character's bytes begin within another's: one is in the set where its bytes are.)
        public (int From, int Length) Of(ReadOnlySpan<byte> text, int row)
        {
            ReadOnlySpan<byte> set = sets.Bytes(row);
            int from = 0, end = text.Length;
            while (atStart && from < end && Rune.DecodeFromUtf8(text[from..end], out _, out int read) == OperationStatus.Done && set.IndexOf(text.Slice(from, read)) >= 0) from += read;
            while (atEnd && from < end && Rune.DecodeLastFromUtf8(text[from..end], out _, out int read) == OperationStatus.Done && set.IndexOf(text[(end - read)..end]) >= 0) end -= read;
            return (from, end - from);
        }
    }

    /// <summary>As <see cref="Replaced(in ColumnBlock, ReadOnlyMemory{byte}, ReadOnlyMemory{byte}, BlockScratch, MapMemo, ReadOnlySpan{ulong})"/> with what is searched for and what comes in its place of each row; nothing searched for: the string as it is.</summary>
    public static ColumnBlock Replaced(in ColumnBlock texts, in ColumnBlock search, in ColumnBlock replacement, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock flat = Flattened(texts, search.Length, scratch), wanted = Flattened(search, texts.Length, scratch), put = Flattened(replacement, texts.Length, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, wanted, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, put, scratch);
        return RewrittenByRow(flat, new ReplaceByRow(wanted, put), flat.Valid, scratch, room);
    }

    private readonly struct ReplaceByRow(ColumnBlock search, ColumnBlock replacement) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => search.Bytes(row) is { IsEmpty: false } wanted ? Replace.Most(text, wanted, replacement.Bytes(row)) : text.Length;

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            ReadOnlySpan<byte> wanted = search.Bytes(row);
            if (!wanted.IsEmpty) return Replace.Write(text, to, wanted, replacement.Bytes(row));
            text.CopyTo(to);
            return text.Length;
        }
    }

    /// <summary>Each string <paramref name="times"/> times (Int64) one behind another: the empty one for 0 and below.</summary>
    public static ColumnBlock Repeated(in ColumnBlock texts, in ColumnBlock times, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock flat = Flattened(texts, times.Length, scratch), many = BlockKernels.Flatten(times, StorageType.Int64, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, many, scratch);
        return RewrittenByRow(flat, new Repeat((long*)many.Values), flat.Valid, scratch, room);
    }

    /// <summary>
    /// Int64 numbers in the digits 0 to 9 and A to Z to a base from 2 to 36, with zeros before them up to a length from 0 to 64 (both Int64, of the row); null where one of the
    /// three is null or outside of that, and for a number below 0.
    /// </summary>
    public static ColumnBlock InBase(in ColumnBlock numbers, in ColumnBlock bases, in ColumnBlock lengths, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock flat = BlockKernels.Flatten(numbers, StorageType.Int64, scratch), by = BlockKernels.Flatten(bases, StorageType.Int64, scratch), least = BlockKernels.Flatten(lengths, StorageType.Int64, scratch);
        by.Valid = BlockKernels.ValidInBoth(by, least, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, by, scratch);
        return MadeByRow(flat, new BaseDigits((long*)by.Values, (long*)least.Values), scratch, room);
    }

    private readonly struct BaseDigits(long* bases, long* lengths) : IMaker
    {
        public static bool MayLack => true;

        public long Most(in ColumnBlock flat, ulong* rows) => 64L * Rows(flat, rows);

        public bool TryShort(in ColumnBlock flat, int row, UInt128* view) => false;

        public int Write(in ColumnBlock flat, int row, Span<byte> to)
        {
            long number = ((long*)flat.Values)[row], by = bases[row], length = lengths[row];
            if (number < 0 || by is < 2 or > 36 || length is < 0 or > 64) return -1;
            int count = 0;
            do
            {
                (number, long digit) = Math.DivRem(number, by);
                to[count++] = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"u8[(int)digit];
            }
            while (number != 0);
            while (count < length) to[count++] = (byte)'0';
            to[..count].Reverse();
            return count;
        }
    }

    /// <summary>
    /// A bar for each Float64 number: as much of a width (from 1 to 1000 characters) as the number is of the way from a least to a greatest one, in blocks (█) and an eighth part
    /// of one, filled up with spaces. Empty at the least, below it and for a NaN, full at the greatest and above. Null where one is, and for another width.
    /// </summary>
    public static ColumnBlock Bars(in ColumnBlock numbers, in ColumnBlock least, in ColumnBlock greatest, in ColumnBlock widths, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock flat = BlockKernels.Flatten(numbers, StorageType.Float64, scratch), low = BlockKernels.Flatten(least, StorageType.Float64, scratch);
        ColumnBlock high = BlockKernels.Flatten(greatest, StorageType.Float64, scratch), wide = BlockKernels.Flatten(widths, StorageType.Float64, scratch);
        low.Valid = BlockKernels.ValidInBoth(low, high, scratch);
        wide.Valid = BlockKernels.ValidInBoth(wide, low, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, wide, scratch);
        return MadeByRow(flat, new Bar((double*)low.Values, (double*)high.Values, (double*)wide.Values), scratch, room);
    }

    private readonly struct Bar(double* least, double* greatest, double* widths) : IMaker
    {
        // (█ and its parts have three bytes each in UTF-8.)
        private const int BlockBytes = 3;

        public static bool MayLack => true;

        public long Most(in ColumnBlock flat, ulong* rows)
        {
            long total = 0;
            for (int row = 0; row < flat.Length; row++)
            {
                if (IsSet(rows, row) && widths[row] is >= 1 and <= 1000) total += BlockBytes * ((long)widths[row] + 1);
            }
            return total;
        }

        public bool TryShort(in ColumnBlock flat, int row, UInt128* view) => false;

        public int Write(in ColumnBlock flat, int row, Span<byte> to)
        {
            double number = ((double*)flat.Values)[row], low = least[row], high = greatest[row], width = widths[row];
            if (width is not (>= 1 and <= 1000)) return -1;
            double drawn = double.IsNaN(high) || !(number > low) ? 0 : number >= high ? width : width * (number - low) / (high - low);
            int eighths = double.IsFinite(drawn) ? (int)(drawn * 8) : 0, written = 0, used = 0;
            for (; used < eighths / 8; used++) Put("█"u8, to);
            if (eighths % 8 is > 0 and var part)
            {
                // (▏ is an eighth, U+258F; ▉ seven of them, U+2589.)
                Put([0xE2, 0x96, (byte)(0x90 - part)], to);
                used++;
            }
            for (; used < (int)width; used++) to[written++] = (byte)' ';
            return written;

            void Put(ReadOnlySpan<byte> block, Span<byte> to)
            {
                block.CopyTo(to[written..]);
                written += BlockBytes;
            }
        }
    }

    private static ColumnBlock MadeByRow<TMaker>(in ColumnBlock flat, TMaker maker, BlockScratch scratch, TextRoom? room) where TMaker : struct, IMaker
    {
        ulong* none = null;
        return new EachMade<TMaker>(maker).Of(flat, flat.Valid, scratch, room, ref none);
    }

    private readonly struct Repeat(long* times) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row)
        {
            Int128 bytes = (Int128)text.Length * Math.Max(0, times[row]);
            return bytes <= int.MaxValue ? (int)bytes : throw new NotSupportedException($"A text of {text.Length} bytes repeated {times[row]} times is more than a text holds (2 GB).");
        }

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            int bytes = Most(text, row);
            if (bytes == 0) return 0;
            text.CopyTo(to);
            // What is written so far behind itself.
            for (int written = text.Length; written < bytes; written *= 2) to[..Math.Min(written, bytes - written)].CopyTo(to[written..]);
            return bytes;
        }
    }

    /// <summary>
    /// Each string with every character (code point) of <paramref name="characters"/> changed to the one that stands for it there, or left out.
    /// </summary>
    public static ColumnBlock Translated(in ColumnBlock texts, Translation characters, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        Rewritten(texts, new Translate(characters), scratch, memo, wanted);

    /// <summary>
    /// What <see cref="Translated"/> changes characters to: each of the first string to the one at the same place of the second, or to none where that has fewer; of
    /// a character that is there twice the first place counts.
    /// </summary>
    public sealed class Translation
    {
        private const int Same = -1, Gone = -2;

        private readonly int[] _ascii = new int[128];
        private readonly Dictionary<int, int> _others = [];

        /// <summary>By how much the bytes of a string grow at most: a character of one byte may become one of four.</summary>
        public int Growth { get; } = 1;

        public Translation(string from, string to)
        {
            _ascii.AsSpan().Fill(Same);
            Rune[] targets = [.. to.EnumerateRunes()];
            int next = 0;
            foreach (Rune character in from.EnumerateRunes())
            {
                int place = next++;
                int target = place < targets.Length ? targets[place].Value : Gone;
                if (!character.IsAscii) _others.TryAdd(character.Value, target);
                else if (_ascii[character.Value] == Same) _ascii[character.Value] = target;
                else continue;
                if (place < targets.Length) Growth = Math.Max(Growth, (targets[place].Utf8SequenceLength + character.Utf8SequenceLength - 1) / character.Utf8SequenceLength);
            }
        }

        public int Write(ReadOnlySpan<byte> text, Span<byte> to)
        {
            int written = 0;
            for (int at = 0; at < text.Length;)
            {
                int read = 1, target;
                if (text[at] < 128) target = _ascii[text[at]];
                else target = Rune.DecodeFromUtf8(text[at..], out Rune character, out read) == OperationStatus.Done ? _others.GetValueOrDefault(character.Value, Same) : Same;
                if (target >= 0) written += new Rune(target).EncodeToUtf8(to[written..]);
                else if (target == Same)
                {
                    text.Slice(at, read).CopyTo(to[written..]);
                    written += read;
                }
                at += read;
            }
            return written;
        }
    }

    private readonly struct Translate(Translation characters) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => checked(text.Length * characters.Growth);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => characters.Write(text, to);
    }

    /// <summary>The first character (code point) of each string as its number, an Int32: null for an empty string.</summary>
    public static ColumnBlock CodePoints(in ColumnBlock texts, BlockScratch scratch, MapMemo? memo = null) => MapKernel.OrNull(texts, StorageType.Views, new EachRead<int, FirstCharacter>(), scratch, memo);

    private readonly struct FirstCharacter : IRead<int>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out int value)
        {
            Rune.DecodeFromUtf8(text, out Rune first, out _);
            value = text.IsEmpty ? 0 : first.Value;
            return !text.IsEmpty;
        }
    }

    /// <summary>The first UTF-16 unit of each string, an Int32 (the high surrogate of a character of two): null for an empty string.</summary>
    public static ColumnBlock CodeUnits(in ColumnBlock texts, BlockScratch scratch, MapMemo? memo = null) => MapKernel.OrNull(texts, StorageType.Views, new EachRead<int, FirstUnit>(), scratch, memo);

    private readonly struct FirstUnit : IRead<int>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out int value)
        {
            Rune.DecodeFromUtf8(text, out Rune first, out _);
            value = text.IsEmpty ? 0 : Units(first).High;
            return !text.IsEmpty;
        }
    }

    /// <summary>The character of each UTF-16 unit (UInt16) as a string; a surrogate alone is no character, and U+FFFD, as .NET writes it in UTF-8.</summary>
    public static ColumnBlock OfCodeUnits(in ColumnBlock units, BlockScratch scratch, MapMemo? memo = null) => MapKernel.Run(units, StorageType.UInt16, new EachUnit(), scratch, out _, memo);

    private readonly struct EachUnit : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock flat, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            UInt128* views = scratch.RentPointer<UInt128>(flat.Length); // every view is written
            for (int row = 0; row < flat.Length; row++)
            {
                views[row] = default;
                if (!IsSet(rows, row)) continue;
                Rune character = Rune.TryCreate(((char*)flat.Values)[row], out Rune whole) ? whole : Rune.ReplacementChar;
                *(int*)(views + row) = character.EncodeToUtf8(new((byte*)(views + row) + 4, BytesTests.MaxInline));
            }
            return ColumnBlock.Flat(StorageType.Views, views, flat.Valid, flat.Length);
        }
    }

    /// <summary>The character of each number (Int64) as a string: null where Unicode has none of it (below 0, a surrogate, above 10FFFF).</summary>
    public static ColumnBlock OfCodePoints(in ColumnBlock codes, BlockScratch scratch, MapMemo? memo = null) => MapKernel.OrNull(codes, StorageType.Int64, new EachCharacter(), scratch, memo);

    private readonly struct EachCharacter : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock flat, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            UInt128* views = scratch.RentPointer<UInt128>(flat.Length); // every view is written
            for (int row = 0; row < flat.Length; row++)
            {
                views[row] = default;
                if (!IsSet(rows, row)) continue;
                long code = ((long*)flat.Values)[row];
                if (code is < 0 or > 0x10FFFF || !Rune.TryCreate((int)code, out Rune character)) MapKernel.Fail(ref failed, row, flat.Length, scratch);
                else *(int*)(views + row) = character.EncodeToUtf8(new((byte*)(views + row) + 4, BytesTests.MaxInline));
            }
            return ColumnBlock.Flat(StorageType.Views, views, flat.Valid, flat.Length);
        }
    }

    /// <summary>
    /// What .NET's <see cref="string.CompareOrdinal(string, string)"/> gives for the two strings of each row (<paramref name="ignoresCase"/>:
    /// <see cref="string.Compare(string, string, StringComparison)"/> with <see cref="StringComparison.OrdinalIgnoreCase"/>), an Int32: the difference of the first UTF-16 units that differ, or,
    /// where one is the start of the other, of the lengths (not always: see within); a null comes before every string and equals another.
    /// </summary>
    public static ColumnBlock Compared(in ColumnBlock first, in ColumnBlock second, bool ignoresCase, BlockScratch scratch)
    {
        ColumnBlock x = Flattened(first, second.Length, scratch), y = Flattened(second, first.Length, scratch);
        int* results = scratch.RentPointer<int>(x.Length); // every row is written
        for (int row = 0; row < x.Length; row++)
        {
            bool isX = IsValid(x, row), isY = IsValid(y, row);
            results[row] = isX && isY ? Compare(x.Bytes(row), y.Bytes(row), ignoresCase) : isX.CompareTo(isY);
        }
        return ColumnBlock.Flat(StorageType.Int32, results, null, x.Length);
    }

    private static int Compare(ReadOnlySpan<byte> x, ReadOnlySpan<byte> y, bool ignoresCase)
    {
        if (!ignoresCase)
        {
            int same = x.CommonPrefixLength(y);
            if (same == x.Length || same == y.Length)
            {
                // One is the other's start. (.NET looks at the first two units before all else, and behind a string of fewer it finds a zero.)
                ReadOnlySpan<byte> rest = same < x.Length ? x[same..] : y[same..];
                int units = Encoding.UTF8.GetCharCount(x[..same]), by = !rest.IsEmpty && units <= 1 ? First(rest) : 0;
                if (by == 0) by = Encoding.UTF8.GetCharCount(rest);
                return same < x.Length ? by : -by;
            }
            // From the start of the character on that has the first byte that differs.
            while (same > 0 && (same < x.Length && (x[same] & 0xC0) == 0x80 || same < y.Length && (y[same] & 0xC0) == 0x80)) same--;
            x = x[same..];
            y = y[same..];
        }
        while (!x.IsEmpty && !y.IsEmpty)
        {
            Rune.DecodeFromUtf8(x, out Rune a, out int readA);
            Rune.DecodeFromUtf8(y, out Rune b, out int readB);
            if (ignoresCase) (a, b) = (Folded(a), Folded(b));
            if (a != b)
            {
                // (Without case .NET says of a character of two units and one of one no more than which comes first, and takes two of two units by their numbers.)
                if (ignoresCase && !(a.IsBmp && b.IsBmp)) return a.IsBmp ? -1 : b.IsBmp ? 1 : a.Value - b.Value;
                var (high, low) = Units(a);
                var (otherHigh, otherLow) = Units(b);
                return high != otherHigh ? high - otherHigh : low - otherLow;
            }
            x = x[readA..];
            y = y[readB..];
        }
        return Encoding.UTF8.GetCharCount(x) - Encoding.UTF8.GetCharCount(y);

        static int First(ReadOnlySpan<byte> text)
        {
            Rune.DecodeFromUtf8(text, out Rune first, out _);
            return Units(first).High;
        }
    }

    /// <summary>The UTF-16 units of a character: one, and 0, or a pair of surrogates.</summary>
    private static (int High, int Low) Units(Rune character) => character.IsBmp ? (character.Value, 0) : ((character.Value - 0x10000 >> 10) + 0xD800, (character.Value & 0x3FF) + 0xDC00);

    /// <summary>A character as <see cref="StringComparison.OrdinalIgnoreCase"/> compares it: in upper case, but the long s, which is no S.</summary>
    private static Rune Folded(Rune character) => character.Value == 0x17F ? character : Rune.ToUpperInvariant(character);

    // The strings of so many rows as views.
    private static ColumnBlock Flattened(in ColumnBlock texts, int rows, BlockScratch scratch) =>
        texts.Length == rows ? BlockKernels.Flatten(texts, StorageType.Views, scratch) : throw new ArgumentException($"Blocks of {texts.Length} and {rows} rows.");

    private static bool IsSet(ulong* mask, int row) => MapKernel.IsSet(mask, row);
}
