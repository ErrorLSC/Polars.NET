using System.Buffers;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Text;
using System.Text.RegularExpressions;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

// Strings tested for a pattern, taken out by one, replaced and taken apart, and taken apart at a text. A null string gives null; rows no one reads (`wanted`) are not looked at.
internal static unsafe partial class TextBlocks
{
    /// <summary>What a thread needs to match strings: its reader, and room for those it makes.</summary>
    internal sealed class PatternWork(TextPattern pattern) : IDisposable
    {
        public TextPattern.Reader Reader { get; } = new(pattern);

        public TextRoom Room { get; } = new();

        public NativeBufferWriter Made { get; } = new();

        public void Dispose()
        {
            Reader.Dispose();
            Room.Dispose();
            Made.Dispose();
        }
    }

    /// <summary>Whether each string has a match.</summary>
    public static ColumnBlock Matched(in ColumnBlock texts, TextPattern.Reader reader, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        ulong* holds = Bits(flat.Length, scratch); // set by OR
        for (int row = 0; row < flat.Length; row++)
        {
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            ReadOnlySpan<byte> text = flat.Bytes(row);
            int at = 0;
            bool does = reader.Pattern.Runs is { } runs ? runs.Next(text, ref at, out _) : reader.Pattern.Bytes is not null ? reader.Next(text, ref at, out _) : reader.MayMatch(text) && reader.IsMatch(reader.Read(text));
            if (does) holds[row >> 6] |= 1UL << (row & 63);
        }
        return ColumnBlock.Flat(StorageType.Bit, holds, flat.Valid, flat.Length);
    }

    /// <summary>How many matches each string has, one behind another, as UInt32.</summary>
    public static ColumnBlock CountMatches(in ColumnBlock texts, TextPattern.Reader reader, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        uint* counts = scratch.RentPointer<uint>(flat.Length); // every row is written
        for (int row = 0; row < flat.Length; row++)
        {
            counts[row] = 0;
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            TextPattern.Matches matches = reader.Find(flat.Bytes(row));
            while (matches.Next(out _, out _)) counts[row]++;
        }
        return ColumnBlock.Flat(StorageType.UInt32, counts, flat.Valid, flat.Length);
    }

    /// <summary>The first match of each string, or what group <paramref name="group"/> captured of it (0: the whole); null where there is none, or the group took no part. Views of the same buffers.</summary>
    public static ColumnBlock Extracted(in ColumnBlock texts, TextPattern.Reader reader, int group, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch), result = flat;
        UInt128* target = scratch.RentPointer<UInt128>(flat.Length); // every view is written
        ulong* found = Bits(flat.Length, scratch); // set by OR
        for (int row = 0; row < flat.Length; row++)
        {
            target[row] = default;
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            ReadOnlySpan<byte> text = flat.Bytes(row);
            int from, end;
            if (reader.Pattern.IsWhole(group))
            {
                if (!reader.Find(text).Next(out from, out end)) continue;
            }
            else if (reader.Pattern.Bytes is not null)
            {
                int at = 0;
                if (!reader.Next(text, ref at, out ReadOnlySpan<int> places) || places[2 * group] < 0) continue;
                (from, end) = (places[2 * group], places[2 * group + 1]);
            }
            else
            {
                if (!reader.MayMatch(text)) continue;
                ReadOnlySpan<char> units = reader.Read(text);
                Group captured = reader.First(units).Groups[group];
                if (!captured.Success) continue;
                (from, end) = (reader.ByteOf(units, captured.Index), reader.ByteOf(units, captured.Index + captured.Length));
            }
            SetPart(target + row, flat, row, from, end - from);
            found[row >> 6] |= 1UL << (row & 63);
        }
        result.Values = target;
        result.Valid = found;
        return result;
    }

    /// <summary>
    /// Each string with its matches, <paramref name="most"/> of them at most, replaced by <paramref name="replacement"/>: a text, or with
    /// <paramref name="isPlain"/> false one that names groups as .NET's does (<c>$1</c>, <c>${name}</c>, <c>$$</c>).
    /// </summary>
    public static ColumnBlock Replaced(in ColumnBlock texts, PatternWork work, string replacement, bool isPlain, int most, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        TextPattern.Reader reader = work.Reader;
        NativeBufferWriter made = work.Made;
        made.ResetWrittenCount();
        byte[] put = isPlain ? Encoding.UTF8.GetBytes(replacement) : [];
        (byte[] Text, int Group)[]? pieces = isPlain ? null : PiecesOf(replacement, reader.Pattern.Groups);
        // Those with a match are made one behind another first; where each lies, -1 the ones that stay as they are.
        int* starts = scratch.RentPointer<int>(flat.Length), lengths = scratch.RentPointer<int>(flat.Length);
        for (int row = 0; row < flat.Length; row++)
        {
            starts[row] = -1;
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            ReadOnlySpan<byte> text = flat.Bytes(row);
            int start = made.WrittenCount, done = 0, left = most;
            if (isPlain)
            {
                TextPattern.Matches matches = reader.Find(text);
                while (left > 0 && matches.Next(out int from, out int end))
                {
                    left--;
                    made.Write(text[done..from]);
                    made.Write(put);
                    done = end;
                }
            }
            else if (pieces is not null && reader.Pattern.Bytes is not null)
            {
                for (int at = 0; left > 0 && reader.Next(text, ref at, out ReadOnlySpan<int> places); left--)
                {
                    made.Write(text[done..places[0]]);
                    foreach (var (plain, group) in pieces)
                    {
                        made.Write(plain);
                        if (group >= 0 && places[2 * group] >= 0) made.Write(text[places[2 * group]..places[2 * group + 1]]);
                    }
                    done = places[1];
                }
            }
            else
            {
                if (!reader.MayMatch(text)) continue;
                ReadOnlySpan<char> units = reader.Read(text);
                for (Match match = reader.First(units); match.Success && left > 0; match = match.NextMatch(), left--)
                {
                    int from = reader.ByteOf(units, match.Index);
                    made.Write(text[done..from]);
                    if (pieces is not null)
                    {
                        foreach (var (plain, group) in pieces)
                        {
                            made.Write(plain);
                            if (group < 0 || match.Groups[group] is not { Success: true } captured) continue;
                            int at = reader.ByteOf(units, captured.Index);
                            made.Write(text[at..reader.ByteOf(units, captured.Index + captured.Length)]);
                        }
                    }
                    else
                    {
                        string result = match.Result(replacement);
                        made.Advance(Encoding.UTF8.GetBytes(result, made.GetSpan(Encoding.UTF8.GetMaxByteCount(result.Length))));
                    }
                    done = reader.ByteOf(units, match.Index + match.Length);
                }
            }
            if (done == 0 && made.WrittenCount == start && left == most) continue;
            made.Write(text[done..]);
            (starts[row], lengths[row]) = (start, made.WrittenCount - start);
        }
        return Rewritten(flat, new MadeBefore(made.WrittenSpan, starts, lengths), scratch, work.Room);
    }

    // A replacement as texts and the group behind each (-1: none), where it names groups by number alone (`$1`, `${1}`, and `$$`); null for any other.
    private static (byte[] Text, int Group)[]? PiecesOf(string replacement, int groups)
    {
        List<(byte[], int)> pieces = [];
        StringBuilder text = new();
        for (int i = 0; i < replacement.Length; i++)
        {
            if (replacement[i] != '$')
            {
                text.Append(replacement[i]);
                continue;
            }
            ReadOnlySpan<char> rest = replacement.AsSpan(i + 1);
            if (rest.StartsWith("$"))
            {
                text.Append('$');
                i++;
                continue;
            }
            // (More digits than one are .NET's to read: $12 may be the group 1 and a 2.)
            bool isBraced = rest.Length >= 3 && rest[0] == '{' && rest[2] == '}';
            char digit = isBraced ? rest[1] : rest.Length > 0 && !(rest.Length > 1 && char.IsAsciiDigit(rest[1])) ? rest[0] : ' ';
            if (!char.IsAsciiDigit(digit) || digit - '0' > groups) return null;
            pieces.Add((Encoding.UTF8.GetBytes(text.ToString()), digit - '0'));
            text.Clear();
            i += isBraced ? 3 : 1;
        }
        pieces.Add((Encoding.UTF8.GetBytes(text.ToString()), -1));
        return [.. pieces];
    }

    private readonly struct MadeBefore(ReadOnlySpan<byte> made, int* starts, int* lengths) : IRewrite
    {
        private readonly byte* _made = (byte*)System.Runtime.CompilerServices.Unsafe.AsPointer(ref MemoryMarshal.GetReference(made)); // native memory

        public int Most(ReadOnlySpan<byte> text, int row) => starts[row] < 0 ? text.Length : lengths[row];

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            ReadOnlySpan<byte> made = starts[row] < 0 ? text : new(_made + starts[row], lengths[row]);
            made.CopyTo(to);
            return made.Length;
        }
    }

    /// <summary>All matches of each string as a list, or what group <paramref name="group"/> captured of each: null where it took no part.</summary>
    public static ColumnBlock AllExtracted(in ColumnBlock texts, TextPattern.Reader reader, int group, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        PartLists lists = new(flat, scratch);
        for (int row = 0; row < flat.Length; row++)
        {
            lists.Begin(row);
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            ReadOnlySpan<byte> text = flat.Bytes(row);
            if (reader.Pattern.IsWhole(group))
            {
                TextPattern.Matches matches = reader.Find(text);
                while (matches.Next(out int from, out int end)) lists.Add(from, end - from);
                continue;
            }
            if (reader.Pattern.Bytes is not null)
            {
                for (int at = 0; reader.Next(text, ref at, out ReadOnlySpan<int> places);) lists.Add(Math.Max(0, places[2 * group]), places[2 * group] < 0 ? -1 : places[2 * group + 1] - places[2 * group]);
                continue;
            }
            if (!reader.MayMatch(text)) continue;
            ReadOnlySpan<char> units = reader.Read(text);
            for (Match match = reader.First(units); match.Success; match = match.NextMatch())
            {
                Group captured = match.Groups[group];
                int start = captured.Success ? reader.ByteOf(units, captured.Index) : 0;
                lists.Add(start, captured.Success ? reader.ByteOf(units, captured.Index + captured.Length) - start : -1);
            }
        }
        return lists.End();
    }

    /// <summary>The parts of each string between its matches as a list (the string alone where it has none), and what groups captured behind each part, as .NET's <c>Regex.Split</c> has it.</summary>
    public static ColumnBlock Split(in ColumnBlock texts, TextPattern.Reader reader, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        PartLists lists = new(flat, scratch);
        for (int row = 0; row < flat.Length; row++)
        {
            lists.Begin(row);
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            ReadOnlySpan<byte> text = flat.Bytes(row);
            int done = 0;
            if (reader.Pattern.Groups == 0)
            {
                TextPattern.Matches matches = reader.Find(text);
                while (matches.Next(out int from, out int end))
                {
                    lists.Add(done, from - done);
                    done = end;
                }
            }
            else if (reader.MayMatch(text))
            {
                ReadOnlySpan<char> units = reader.Read(text);
                for (Match match = reader.First(units); match.Success; match = match.NextMatch())
                {
                    lists.Add(done, reader.ByteOf(units, match.Index) - done);
                    for (int g = 1; g < match.Groups.Count; g++)
                    {
                        if (match.Groups[g] is not { Success: true } captured) continue;
                        int start = reader.ByteOf(units, captured.Index);
                        lists.Add(start, reader.ByteOf(units, captured.Index + captured.Length) - start);
                    }
                    done = reader.ByteOf(units, match.Index + match.Length);
                }
            }
            lists.Add(done, text.Length - done);
        }
        return lists.End();
    }

    /// <summary>
    /// The parts of each string between the separators of its row as a list: the string alone where it has none, each of its characters where the
    /// separator is the empty text. Null where the string or the separator is.
    /// </summary>
    public static ColumnBlock Split(in ColumnBlock texts, in ColumnBlock separators, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock flat = Flattened(texts, separators.Length, scratch), between = Flattened(separators, texts.Length, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, between, scratch);
        PartLists lists = new(flat, scratch);
        for (int row = 0; row < flat.Length; row++)
        {
            lists.Begin(row);
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            Parted parts = new(flat.Bytes(row), between.Bytes(row));
            while (parts.Next(out int from, out int length)) lists.Add(from, length);
        }
        return lists.End();
    }

    /// <summary>
    /// Of the parts of each string between the separators of its row (<see cref="Split(in ColumnBlock, in ColumnBlock, ReadOnlySpan{ulong}, BlockScratch)"/>)
    /// the one with the number <paramref name="numbers"/> (Int64) says, from 1, below 0 from the last; the empty text where there is none. With
    /// <paramref name="upTo"/> the string up to the end of that part, below 0 from its start on: the whole one where it has fewer. Views of the same buffers.
    /// </summary>
    public static ColumnBlock Parts(in ColumnBlock texts, in ColumnBlock separators, in ColumnBlock numbers, bool upTo, BlockScratch scratch)
    {
        ColumnBlock flat = Flattened(texts, separators.Length, scratch), between = Flattened(separators, texts.Length, scratch), many = BlockKernels.Flatten(numbers, StorageType.Int64, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, between, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, many, scratch);
        return Parts(flat, new NumberedPart(between, (long*)many.Values, upTo), scratch);
    }

    private readonly struct NumberedPart(ColumnBlock separators, long* numbers, bool upTo) : IPart
    {
        public (int From, int Length) Of(ReadOnlySpan<byte> text, int row)
        {
            long number = numbers[row];
            ReadOnlySpan<byte> separator = separators.Bytes(row);
            // (Up to the n-th of no separator at all there is nothing.)
            if (number == 0 || upTo && separator.IsEmpty) return (0, 0);
            if (number < 0 && separator.Length == 1)
            {
                // (One byte lies in no two places at once: from the end the parts are the same.)
                int end = text.Length;
                while (true)
                {
                    int before = text[..end].LastIndexOf(separator[0]);
                    if (++number == 0) return (before + 1, upTo ? text.Length - before - 1 : end - before - 1);
                    if (before < 0) return upTo ? (0, text.Length) : (0, 0);
                    end = before;
                }
            }
            if (number < 0)
            {
                long count = 0;
                Parted counted = new(text, separator);
                while (counted.Next(out _, out _)) count++;
                number += count + 1;
                if (number < 1) return upTo ? (0, text.Length) : (0, 0);
                Parted from = new(text, separator);
                int start, length;
                do from.Next(out start, out length);
                while (--number > 0);
                return (start, upTo ? text.Length - start : length);
            }
            Parted parts = new(text, separator);
            while (parts.Next(out int start, out int length))
            {
                if (--number == 0) return upTo ? (0, start + length) : (start, length);
            }
            return upTo ? (0, text.Length) : (0, 0);
        }
    }

    /// <summary>The parts of a string between separators, one after another; without a separator (the empty text) its characters, and of the empty string itself.</summary>
    private ref struct Parted(ReadOnlySpan<byte> text, ReadOnlySpan<byte> separator)
    {
        private readonly ReadOnlySpan<byte> _text = text, _separator = separator;
        private readonly bool _isByte = separator.Length == 1;
        private int _at;

        // Of a separator of one byte: where it is among 32 bytes, those from `_seen` on not looked at yet.
        private uint _found;
        private int _from, _seen;

        public bool Next(out int from, out int length)
        {
            (from, length) = (_at, 0);
            if (_at < 0) return false;
            if (_isByte)
            {
                while (_found == 0 && _seen <= _text.Length - Vector256<byte>.Count)
                {
                    _from = _seen;
                    _found = Vector256.Equals(Vector256.LoadUnsafe(ref MemoryMarshal.GetReference(_text), (nuint)_seen), Vector256.Create(_separator[0])).ExtractMostSignificantBits();
                    _seen += Vector256<byte>.Count;
                }
                int next;
                if (_found != 0)
                {
                    next = _from + BitOperations.TrailingZeroCount(_found);
                    _found &= _found - 1;
                }
                else
                {
                    // (Behind the last whole 32: one byte after another.)
                    next = Math.Max(_seen, _at);
                    byte wanted = _separator[0];
                    while (next < _text.Length && _text[next] != wanted) next++;
                    _seen = next + 1;
                }
                length = Math.Min(next, _text.Length) - _at;
                _at = next >= _text.Length ? -1 : next + 1;
                return true;
            }
            ReadOnlySpan<byte> left = _text[_at..];
            if (_separator.IsEmpty)
            {
                length = Math.Min(left.Length, Skip(left, 1));
                _at = _at + length >= _text.Length ? -1 : _at + length;
                return true;
            }
            int end = left.IndexOf(_separator);
            length = end < 0 ? left.Length : end;
            _at = end < 0 ? -1 : _at + end + _separator.Length;
            return true;
        }
    }

    // Lists of parts of the strings of their rows: views over the same buffers, one list after another.
    private ref struct PartLists(in ColumnBlock texts, BlockScratch scratch)
    {
        private readonly ColumnBlock _texts = texts;
        private readonly int* _offsets = scratch.RentPointer<int>(texts.Length + 1); // written row by row
        private UInt128* _items = scratch.RentPointer<UInt128>(Math.Max(16, 2 * texts.Length));
        private int _room = Math.Max(16, 2 * texts.Length), _count, _row;
        private bool _hasNulls;

        public void Begin(int row) => _offsets[_row = row] = _count;

        /// <summary>One more item of the row's list; of a length below 0 a null.</summary>
        public void Add(int from, int length)
        {
            if (_count == _room)
            {
                UInt128* more = scratch.RentPointer<UInt128>(checked(2 * _room));
                new ReadOnlySpan<UInt128>(_items, _count).CopyTo(new(more, _count));
                _items = more;
                _room *= 2;
            }
            if (length < 0)
            {
                _hasNulls = true;
                *(int*)(_items + _count++) = -1; // told from a string at the end
                return;
            }
            SetPart(_items + _count++, _texts, _row, from, length);
        }

        public ColumnBlock End()
        {
            _offsets[_texts.Length] = _count;
            ColumnBlock* items = scratch.RentPointer<ColumnBlock>(1);
            *items = _texts;
            items->Values = _items;
            items->Valid = null;
            if (_hasNulls)
            {
                items->Valid = Bits(_count, scratch); // set by OR
                for (int i = 0; i < _count; i++)
                {
                    if (*(int*)(_items + i) < 0) _items[i] = default;
                    else items->Valid[i >> 6] |= 1UL << (i & 63);
                }
            }
            items->Length = _count;
            return new ColumnBlock { Storage = StorageType.List, Values = _offsets, Valid = _texts.Valid, Length = _texts.Length, Entries = items };
        }
    }

    /// <summary>Whether each string is of the shape of a LIKE pattern: its bytes, any one character and any text (<see cref="LikePattern"/>).</summary>
    public static ColumnBlock Like(in ColumnBlock texts, LikePattern pattern, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        ulong* holds = Bits(flat.Length, scratch); // set by OR
        for (int row = 0; row < flat.Length; row++)
        {
            if (IsValid(flat, row) && NestedBlocks.Has(wanted, row) && pattern.Matches(flat.Bytes(row))) holds[row >> 6] |= 1UL << (row & 63);
        }
        return ColumnBlock.Flat(StorageType.Bit, holds, flat.Valid, flat.Length);
    }

    private static ulong* Bits(int rows, BlockScratch scratch)
    {
        ulong* bits = scratch.RentPointer<ulong>(Masks.Words(rows));
        new Span<ulong>(bits, Masks.Words(rows)).Clear();
        return bits;
    }
}
