using System.Globalization;
using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Json;

namespace Kaminari.Sazanami.Blocks;

// Texts that are JSON changed, compared, and taken apart into rows. A text that is none is refused.
internal static unsafe partial class TextBlocks
{
    /// <summary>
    /// What <paramref name="change"/> makes of each text, and of that beside it in <paramref name="others"/> where it takes two (<see cref="JsonEditor"/>): null where either is, and where
    /// nothing is left; a first that is null alone is merged, or compared, as one that has nothing: the second is what is made.
    /// </summary>
    public static ColumnBlock JsonChanged(
        in ColumnBlock texts, in ColumnBlock others, bool isOfTwo, JsonEdit change, JsonEditor editor, ReadOnlySpan<ulong> wanted, BlockScratch scratch, TextRoom? room, out ulong* failed)
    {
        failed = null;
        int rows = texts.Length;
        ColumnBlock first = BlockKernels.Flatten(texts, StorageType.Views, scratch), second = isOfTwo ? OneOrEach(others, scratch) : default;
        bool isMerge = change is JsonEdit.MergePatch or JsonEdit.DeepMerge or JsonEdit.Difference, isHeld = false;
        TextRows made = new(rows, editor.Made, scratch);
        TextOut o = new(editor.Made);
        for (int row = 0; row < rows; row++)
        {
            int at = second.IndexOf(row);
            bool hasFirst = NestedBlocks.IsValid(first, row);
            if (!NestedBlocks.Has(wanted, row) || !hasFirst && !isMerge || isOfTwo && !NestedBlocks.IsValid(second, at))
            {
                made.Null(row);
                continue;
            }
            // (A second that is one for all rows is read once.)
            if (hasFirst && !editor.First.TryRead(first.Bytes(row)) || isOfTwo && !isHeld && !editor.Second.TryRead(second.Bytes(at)))
            {
                MapKernel.Fail(ref failed, row, rows, scratch);
                made.Null(row);
                continue;
            }
            isHeld = second.Encoding == BlockEncoding.Constant;
            long start = o.Written;
            if (!hasFirst) o.Bytes(editor.Second.Text);
            else if (!editor.Write(change, ref o))
            {
                o.Back(start);
                made.Null(row);
                continue;
            }
            made.Set(row, start, o.Written);
        }
        o.Commit();
        return made.End(room);
    }

    /// <summary>Whether each text has the one beside it in it (<see cref="JsonEditor.Contains"/>); null where either is.</summary>
    public static ColumnBlock JsonContains(in ColumnBlock texts, in ColumnBlock others, JsonEditor editor, ReadOnlySpan<ulong> wanted, BlockScratch scratch, out ulong* failed)
    {
        failed = null;
        int rows = texts.Length;
        ColumnBlock first = BlockKernels.Flatten(texts, StorageType.Views, scratch), second = OneOrEach(others, scratch);
        ulong* has = Bits(rows, scratch), valid = Bits(rows, scratch); // set by OR
        bool isHeld = false;
        for (int row = 0; row < rows; row++)
        {
            int at = second.IndexOf(row);
            if (!NestedBlocks.Has(wanted, row) || !NestedBlocks.IsValid(first, row) || !NestedBlocks.IsValid(second, at)) continue;
            if (!editor.First.TryRead(first.Bytes(row)) || !isHeld && !editor.Second.TryRead(second.Bytes(at)))
            {
                MapKernel.Fail(ref failed, row, rows, scratch);
                continue;
            }
            isHeld = second.Encoding == BlockEncoding.Constant;
            valid[row >> 6] |= 1UL << (row & 63);
            if (editor.Contains()) has[row >> 6] |= 1UL << (row & 63);
        }
        return ColumnBlock.Flat(StorageType.Bit, has, valid, rows);
    }

    // A block that is one value for all rows stays one.
    private static ColumnBlock OneOrEach(in ColumnBlock block, BlockScratch scratch)
    {
        if (block.Encoding != BlockEncoding.Constant) return BlockKernels.Flatten(block, StorageType.Views, scratch);
        ColumnBlock one = block;
        one.Length = Math.Min(1, block.Length);
        one = BlockKernels.Flatten(one, StorageType.Views, scratch);
        one.Encoding = BlockEncoding.Constant;
        one.Length = block.Length;
        return one;
    }

    /// <summary>The fields of an entry of <see cref="JsonEntries"/>, in their order.</summary>
    public static ReadOnlySpan<string> JsonEntryFields => s_entryFields;

    private static readonly string[] s_entryFields = ["key", "value", "type", "atom", "id", "parent", "fullkey", "path"];

    // Where the texts of an entry stand among all written; a length below 0: a null.
    private record struct JsonEntry(int Key, int KeyLength, int Value, int ValueLength, int Type, int TypeLength, int Path, int PathLength, int Around, int AroundLength, int Id, int Parent, bool IsAtom);

    /// <summary>
    /// The items or members of the value of each text at <paramref name="path"/>, or the value itself where it holds none (<paramref name="isTree"/>: the value and all that is in it, each before what it holds), as a list
    /// of structs (<see cref="JsonEntryFields"/>): its name or its number from 0, the value, what it is, the value again where it holds no others and is no null, its number in the text
    /// (each value and each name has one), that of the value around it (in a tree), its own path and that of the value around it. No entry where there is no value; null for null.
    /// </summary>
    public static ColumnBlock JsonEntries(in ColumnBlock texts, string path, JsonPath way, bool isTree, JsonEntriesMemory memory, ReadOnlySpan<ulong> wanted, BlockScratch scratch, out ulong* failed)
    {
        failed = null;
        int rows = texts.Length;
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        int* offsets = scratch.RentPointer<int>(rows + 1); // written row by row
        JsonEntriesMaker maker = new(memory, Encoding.UTF8.GetBytes(path), isTree);
        for (int row = 0; row < rows; row++)
        {
            offsets[row] = memory.Count;
            if (!NestedBlocks.IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            if (memory.Tape.TryRead(flat.Bytes(row))) maker.Add(memory.Tape.At(way));
            else MapKernel.Fail(ref failed, row, rows, scratch);
        }
        offsets[rows] = memory.Count;
        maker.End();
        ColumnBlock* entries = scratch.RentPointer<ColumnBlock>(1);
        *entries = memory.Block(scratch);
        return new() { Storage = StorageType.List, Values = offsets, Valid = flat.Valid, Length = rows, Entries = entries };
    }

    /// <summary>What <see cref="JsonEntries"/> uses from one block to the next. One for each thread.</summary>
    internal sealed class JsonEntriesMemory : IDisposable
    {
        private readonly NativeArray<JsonEntry> _entries = new(64);

        public JsonTape Tape { get; } = new();

        public NativeBufferWriter Texts { get; } = new();

        public int Count { get; private set; }

        public void Clear()
        {
            Count = 0;
            Texts.ResetWrittenCount();
        }

        public void Add(JsonKind kind, int key, int keyLength, int value, int valueLength, int type, int typeLength, int path, int pathLength, int around, int aroundLength, int id, int parent)
        {
            _entries.Grow(Count + 1, Count);
            _entries.At(Count++) = new(key, keyLength, value, valueLength, type, typeLength, path, pathLength, around, aroundLength, id, parent, kind is not (JsonKind.Null or JsonKind.Object or JsonKind.Array));
        }

        /// <summary>All entries, as a block of structs.</summary>
        public ColumnBlock Block(BlockScratch scratch)
        {
            BytesBuffer* buffer = scratch.RentPointer<BytesBuffer>(1);
            ReadOnlySpan<byte> written = Texts.WrittenSpan;
            byte* bytes = scratch.RentPointer<byte>(written.Length + BytesTests.MaxInline);
            written.CopyTo(new(bytes, written.Length));
            *buffer = new(bytes, written.Length);
            ColumnBlock* fields = scratch.RentPointer<ColumnBlock>(s_entryFields.Length);
            ulong* hasKey = Bits(Count, scratch), isAtom = Bits(Count, scratch), hasParent = Bits(Count, scratch); // set by OR
            UInt128* keys = Views(), values = Views(), types = Views(), paths = Views(), arounds = Views();
            ulong* ids = scratch.RentPointer<ulong>(Count), parents = scratch.RentPointer<ulong>(Count);
            for (int i = 0; i < Count; i++)
            {
                ref JsonEntry entry = ref _entries.At(i);
                ulong bit = 1UL << (i & 63);
                keys[i] = default;
                if (entry.KeyLength >= 0)
                {
                    SetAt(keys + i, bytes, entry.Key, entry.KeyLength);
                    hasKey[i >> 6] |= bit;
                }
                SetAt(values + i, bytes, entry.Value, entry.ValueLength);
                if (entry.IsAtom) isAtom[i >> 6] |= bit;
                SetAt(types + i, bytes, entry.Type, entry.TypeLength);
                SetAt(paths + i, bytes, entry.Path, entry.PathLength);
                SetAt(arounds + i, bytes, entry.Around, entry.AroundLength);
                ids[i] = (ulong)entry.Id;
                parents[i] = (ulong)Math.Max(0, entry.Parent);
                if (entry.Parent >= 0) hasParent[i >> 6] |= bit;
            }
            fields[0] = Strings(keys, hasKey);
            fields[1] = Strings(values, null);
            fields[2] = Strings(types, null);
            fields[3] = Strings(values, isAtom);
            fields[4] = ColumnBlock.Flat(StorageType.UInt64, ids, null, Count);
            fields[5] = ColumnBlock.Flat(StorageType.UInt64, parents, hasParent, Count);
            fields[6] = Strings(paths, null);
            fields[7] = Strings(arounds, null);
            return new() { Storage = StorageType.Struct, Width = s_entryFields.Length, Length = Count, Entries = fields };

            UInt128* Views() => scratch.RentPointer<UInt128>(Count);

            ColumnBlock Strings(UInt128* views, ulong* valid)
            {
                ColumnBlock block = ColumnBlock.Flat(StorageType.Views, views, valid, Count);
                block.Buffers = buffer;
                block.BufferCount = 1;
                return block;
            }
        }

        public void Dispose()
        {
            _entries.Dispose();
            Tape.Dispose();
            Texts.Dispose();
        }
    }

    private ref struct JsonEntriesMaker
    {
        private readonly JsonEntriesMemory _memory;
        private readonly bool _isTree;
        private readonly int _pathLength;
        private TextOut _o;

        // Where the text at hand stands among all written.
        private int _text;

        public JsonEntriesMaker(JsonEntriesMemory memory, ReadOnlySpan<byte> path, bool isTree)
        {
            (_memory, _isTree, _pathLength) = (memory, isTree, path.Length);
            memory.Clear();
            _o = new(memory.Texts);
            _o.Bytes(path);
        }

        /// <summary>The entries of the value at <paramref name="node"/> of the tape; below 0: none.</summary>
        public void Add(int node)
        {
            if (node < 0) return;
            _text = (int)_o.Written;
            _o.Bytes(_memory.Tape.Text);
            bool holds = _memory.Tape[node].Kind is JsonKind.Object or JsonKind.Array;
            if (_isTree || !holds) One(node, 0, -1, 0, _pathLength, 0, _pathLength, -1);
            if (holds) Within(node, 0, _pathLength);
        }

        // What is in the object or array at `node`, whose path is `length` bytes from `path` on.
        private void Within(int node, int path, int length)
        {
            JsonTape tape = _memory.Tape;
            JsonNode around = tape[node];
            int item = 0;
            for (int m = node + 1; m < around.Next; m = tape[m].Next, item++)
            {
                int key, keyLength, own;
                if (around.Kind == JsonKind.Object)
                {
                    JsonNode name = tape[m];
                    (key, keyLength) = (_text + name.Start + 1, name.Length - 2);
                    ReadOnlySpan<byte> content = tape.TextOf(m)[1..^1];
                    if (content.Contains((byte)'\\'))
                    {
                        key = (int)_o.Written;
                        keyLength = JsonStrings.Unescape(content, _o.Room(content.Length), 0);
                        _o.Advance(keyLength);
                    }
                    own = Path(path, length);
                    _o.Byte((byte)'.');
                    if (IsPlain(content)) _o.Bytes(content);
                    else Quoted(key, keyLength);
                    m++;
                }
                else
                {
                    key = (int)_o.Written;
                    _o.Format(item);
                    keyLength = (int)_o.Written - key;
                    own = Path(path, length);
                    _o.Byte((byte)'[');
                    _o.Format(item);
                    _o.Byte((byte)']');
                }
                int ownLength = (int)_o.Written - own;
                One(m, key, keyLength, own, ownLength, path, length, _isTree ? node : -1);
                if (_isTree && tape[m].Count > 0) Within(m, own, ownLength);
            }
        }

        // A path that goes on behind another: where it starts.
        private int Path(int path, int length)
        {
            int start = (int)_o.Written;
            _o.Commit();
            Span<byte> to = _o.Room(length);
            _memory.Texts.WrittenSpan.Slice(path, length).CopyTo(to);
            _o.Advance(length);
            return start;
        }

        // A name in quotes, as a path has it: a backslash before a quote and another backslash, and no other escapes.
        private void Quoted(int name, int length)
        {
            _o.Byte((byte)'"');
            for (int i = 0; i < length; i++)
            {
                _o.Commit();
                ReadOnlySpan<byte> rest = _memory.Texts.WrittenSpan.Slice(name + i, length - i);
                int plain = rest.IndexOfAny((byte)'"', (byte)'\\') is >= 0 and var stop ? stop : rest.Length;
                Span<byte> to = _o.Room(plain + 2);
                _memory.Texts.WrittenSpan.Slice(name + i, plain).CopyTo(to);
                i += plain;
                if (i < length) (to[plain], to[plain + 1]) = ((byte)'\\', _memory.Texts.WrittenSpan[name + i]);
                _o.Advance(i < length ? plain + 2 : plain);
            }
            _o.Byte((byte)'"');
        }

        private static bool IsPlain(ReadOnlySpan<byte> name) => !name.IsEmpty && char.IsAsciiLetter((char)name[0]) && !name.ContainsAnyExcept(s_plain);

        private void One(int node, int key, int keyLength, int path, int pathLength, int around, int aroundLength, int parent)
        {
            JsonNode value = _memory.Tape[node];
            ReadOnlySpan<byte> type = JsonScan.TypeOf(value.Kind, _memory.Tape.TextOf(node));
            int at = (int)_o.Written;
            _o.Bytes(type);
            _memory.Add(value.Kind, key, keyLength, _text + value.Start, value.Length, at, type.Length, path, pathLength, around, aroundLength, node, parent);
        }

        public void End() => _o.Commit();
    }

    // What a name in a path is made of that stands there without quotes.
    private static readonly System.Buffers.SearchValues<byte> s_plain = System.Buffers.SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_"u8);
}
