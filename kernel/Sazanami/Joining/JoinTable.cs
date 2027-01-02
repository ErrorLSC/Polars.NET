using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;

namespace Kaminari.Sazanami.Joining;

/// <summary>
/// The rows of a join's build side by their key: built once, by several threads, then read by any number
/// (<see cref="Find"/>). Open addressing with a slot per key: its hash, its rows (or the one row, when no key has two),
/// and how many. In front lies a small Bloom filter, asked while few keys are found.
/// </summary>
/// <remarks>
/// Rows are first scattered by the top bits of their hash into partitions that fit a thread's cache, in order; each is then
/// put into a range of the slots of its own, without locks, so the table does not depend on the threads. A range that
/// filled up would have no end to a search: all are then made anew with twice the slots.
/// A search reads slots of memory alone in its loops, and chooses in the next ones: a loop that does both waits for each
/// load in turn (three times the time on a table larger than the cache). It goes 256 rows at a time, so that what the
/// first loop loaded is still near for the second.
/// </remarks>
internal sealed unsafe class JoinTable : IDisposable
{
    /// <summary>The rows searched for side by side.</summary>
    private const int Step = 256;

    /// <summary>The rows of a partition, about.</summary>
    private const int PartitionRows = 16384;

    /// <summary>The rows a thread hashes at a time (whole mask words).</summary>
    private const int ChunkRows = 16384;

    private const int HashedRows = 2048;

    /// <summary>The filter is asked while fewer than this share of the rows had a key it knew.</summary>
    private const float FilterBelow = 0.7f;

    [StructLayout(LayoutKind.Sequential)]
    private struct Slot
    {
        public ulong Hash;
        public int Row; // where the key's rows start in _rows; or its one row (IsUnique)
        public int Count; // 0: the slot is free
    }

    [StructLayout(LayoutKind.Sequential, Size = 16)]
    private struct Entry
    {
        public ulong Hash;
        public int Row;
    }

    private readonly JoinKeys _keys;
    private readonly BatchKey[] _build;
    private readonly int _length;
    private Slot* _slots;
    private ulong* _filter;
    private int* _rows;
    private int _slotShift, _filterShift, _regionMask;
    private readonly ColumnBlock[] _columns; // of the keys
    private readonly JoinPlaces? _places; // instead of all these, for one whole number of a small range
    private int _nullRow, _nullCount; // the rows of the null key, where it is one that matches

    /// <summary>
    /// Builds the table of the rows of <paramref name="columns"/>, the key columns: flat blocks (strings as views) that
    /// must stay as they are while it is used.
    /// </summary>
    /// <param name="keys">How keys are hashed and compared.</param>
    /// <param name="columns">The key columns.</param>
    /// <param name="length">Their rows.</param>
    /// <param name="threads">The threads that build it, at most.</param>
    /// <param name="byPlace">Whether one whole number of a small range may be an index (<see cref="JoinPlaces"/>); tests of the hash table say no.</param>
    public JoinTable(JoinKeys keys, ReadOnlySpan<ColumnBlock> columns, int length, int threads, bool byPlace = true)
    {
        (_keys, _length, _columns) = (keys, length, [.. columns]);
        _build = new BatchKey[keys.Count];
        foreach (ref readonly ColumnBlock column in columns)
        {
            if (column.Encoding != BlockEncoding.Flat) throw new ArgumentException("The build side's key columns are flat blocks.", nameof(columns));
        }
        // A null that matches nulls has no place.
        if (byPlace && keys.Count == 1 && (!keys.NullsEqual || columns[0].AllValid))
        {
            _places = JoinPlaces.TryBuild(columns[0], length <= 2 * PartitionRows ? 1 : threads, out (Int128, Int128)? range);
            KeyRange = keys.NullsEqual ? null : range; // else a null may be one
            if (_places is not null)
            {
                (Rows, Distinct, IsUnique) = (_places.Rows, _places.Distinct, _places.IsUnique);
                _rows = _places.TakeRows();
                return;
            }
        }
        using BlockScratch none = new();
        keys.Prepare(columns, _build, none);
        try
        {
            Build(length <= 2 * PartitionRows ? 1 : threads);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    /// <summary>The keys.</summary>
    public JoinKeys Keys => _keys;

    /// <summary>The rows that have a key to be found.</summary>
    public int Rows { get; private set; }

    /// <summary>The least and the greatest key, where a key is one whole number (or date, or time) and no null is one; null where that is not so, or there is none.</summary>
    public (Int128 Least, Int128 Greatest)? KeyRange { get; }

    /// <summary>The keys of <see cref="KeyRange"/>, each once in any order; null where there are more than <paramref name="most"/>, or no such range.</summary>
    public long[]? FewKeys(int most)
    {
        if (KeyRange is not var (_, greatest) || greatest > long.MaxValue || Distinct > most || _length > 256L * most) return null;
        return ValuesOf(_columns[0], Distinct);
    }

    /// <summary>
    /// Of keys of several columns the values column <paramref name="column"/> has, each once in any order: no row that has another one there has a key. Null where they are more
    /// than <paramref name="most"/>, or of many rows lie far apart, the column is not of whole numbers (or dates, or times) of 64 bits at most, or a null may be a key.
    /// </summary>
    public long[]? FewValues(int column, int most)
    {
        if (_keys.NullsEqual || _columns[column].Storage is not (StorageType.Int8 or StorageType.UInt8 or StorageType.Int16 or StorageType.UInt16 or StorageType.Int32 or StorageType.UInt32 or StorageType.Int64)) return null;
        return _length <= most ? ValuesOf(_columns[column], _length) : MarksOf(column) is { } marks && marks.Distinct <= most ? marks.Values() : null;
    }

    /// <summary>
    /// The values column <paramref name="column"/> of the keys has, as marks: made when first asked for, going through all rows, and there as long as the table. Null where a null may
    /// be a key, and as <see cref="KeyMarks.Of(in ColumnBlock)"/> says. Made by one thread, that which tells others of the table; then read by any.
    /// </summary>
    public KeyMarks? MarksOf(int column)
    {
        if (_keys.NullsEqual) return null;
        ref (bool Asked, KeyMarks? Marks) known = ref (_marks ??= new (bool, KeyMarks?)[_columns.Length])[column];
        if (!known.Asked) known = (true, KeyMarks.Of(_columns[column]));
        return known.Marks;
    }

    private (bool Asked, KeyMarks? Marks)[]? _marks;

    private long[] ValuesOf(in ColumnBlock column, int about)
    {
        HashSet<long> values = new(about);
        for (int row = 0; row < _length; row++)
        {
            if (column.Valid != null && (column.Valid[row >> 6] >> (row & 63) & 1) == 0) continue;
            values.Add(column.Storage switch
            {
                StorageType.Int8 => ((sbyte*)column.Values)[row],
                StorageType.UInt8 => ((byte*)column.Values)[row],
                StorageType.Int16 => ((short*)column.Values)[row],
                StorageType.UInt16 => ((ushort*)column.Values)[row],
                StorageType.Int32 => ((int*)column.Values)[row],
                StorageType.UInt32 => ((uint*)column.Values)[row],
                _ => ((long*)column.Values)[row],
            });
        }
        return [.. values];
    }

    /// <summary>The distinct keys among them.</summary>
    public int Distinct { get; private set; }

    /// <summary>Whether no key has two rows: <see cref="Find"/> then gives rows, not places of them.</summary>
    public bool IsUnique { get; private set; }

    /// <summary>The rows of the keys found, in the order of the build side for each key.</summary>
    public int* RowsOfKeys => _rows;

    /// <summary>The most keys a chunk of <see cref="KeysWithSeveralRows"/> has.</summary>
    public const int KeysOfChunk = 4096;

    /// <summary>The chunks of <see cref="KeysWithSeveralRows"/>.</summary>
    public int KeyChunks => IsUnique ? 0 : (int)(((_places?.Range ?? 1L << (64 - _slotShift)) + KeysOfChunk - 1) / KeysOfChunk);

    /// <summary>
    /// The keys of a chunk that have more than one row: where the rows of each start in <see cref="RowsOfKeys"/>, and how many they are.
    /// Each such key is in one of the <see cref="KeyChunks"/>, but for the null key where that one matches.
    /// </summary>
    /// <param name="chunk">Which chunk.</param>
    /// <param name="firsts">Room for <see cref="KeysOfChunk"/>.</param>
    /// <param name="counts">Room for as many.</param>
    /// <returns>How many keys there are.</returns>
    public int KeysWithSeveralRows(int chunk, int* firsts, int* counts)
    {
        long from = (long)chunk * KeysOfChunk;
        if (_places is not null) return _places.KeysWithSeveralRows((int)from, (int)Math.Min(_places.Range, from + KeysOfChunk), firsts, counts);
        int keys = 0;
        for (Slot* slot = _slots + from, end = _slots + Math.Min(1L << (64 - _slotShift), from + KeysOfChunk); slot < end; slot++)
        {
            (firsts[keys], counts[keys]) = (slot->Row, slot->Count);
            keys += JoinKeys.One(slot->Count > 1);
        }
        return keys;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Building

    private void Build(int threads)
    {
        int bits = _length <= 2 * PartitionRows ? 0 : Math.Min(10, BitOperations.Log2((uint)(_length / PartitionRows))), partitions = 1 << bits;
        Entry* entries = Allocate<Entry>(_length);
        int* starts = Allocate<int>(partitions + 1);
        try
        {
            int kept = Scatter(entries, starts, bits, threads);
            int nulls = _keys.NullsEqual && _keys.LeavesNullsOut ? _length - kept : 0;
            Rows = kept + nulls;
            // At most three quarters full, and a filter of 8 to 16 bits a row.
            int slotBits = Math.Max(bits + 6, Log2Up(kept + (long)kept / 3)), filterBits = Math.Max(Math.Max(6, bits), Log2Up(kept) - 3);
            _filterShift = 64 - filterBits;
            _filter = Allocate<ulong>(1L << filterBits);
            int distinct;
            while ((distinct = Fill(entries, starts, bits, slotBits, threads)) < 0) slotBits++;
            Distinct = distinct + (nulls > 0 ? 1 : 0);
            IsUnique = distinct == kept && nulls <= 1;
            if (!IsUnique)
            {
                _rows = Allocate<int>(Rows);
                WorkGroup.For(0, partitions, threads, p => List(entries, starts[p], starts[p + 1], p));
            }
            if (nulls > 0) ListNulls(kept, nulls);
        }
        finally
        {
            NativeMemoryPool.Free(entries);
            NativeMemoryPool.Free(starts);
        }

        static int Log2Up(long count) => count <= 1 ? 0 : 64 - BitOperations.LeadingZeroCount((ulong)count - 1);
    }

    private static T* Allocate<T>(long count) where T : unmanaged => (T*)NativeMemoryPool.Alloc(Math.Max(1, count) * sizeof(T));

    /// <summary>The rows with a key, by the top <paramref name="bits"/> of its hash, those of a partition in order; how many there are.</summary>
    private int Scatter(Entry* entries, int* starts, int bits, int threads)
    {
        int partitions = 1 << bits, chunks = (int)(((long)_length + ChunkRows - 1) / ChunkRows);
        int stride = Math.Max(partitions, 16); // each chunk's counts on cache lines of their own
        int* counts = Allocate<int>((long)Math.Max(1, chunks) * stride);
        try
        {
            WorkGroup.For(0, chunks, threads, c =>
            {
                int* own = counts + (long)c * stride;
                new Span<int>(own, partitions).Clear();
                Each(c, (hashes, valid, start, rows) =>
                {
                    if (bits == 0) own[0] += valid == null ? rows : Masks.Count(new ReadOnlySpan<ulong>(valid, Masks.Words(rows)));
                    else if (valid == null) for (int i = 0; i < rows; i++) own[hashes[i] >> (64 - bits)]++;
                    else for (int i = 0; i < rows; i++) own[hashes[i] >> (64 - bits)] += (int)(valid[i >> 6] >> (i & 63) & 1);
                });
            });
            int at = 0;
            for (int p = 0; p < partitions; p++)
            {
                starts[p] = at;
                for (int c = 0; c < chunks; c++)
                {
                    ref int count = ref counts[(long)c * stride + p];
                    (count, at) = (at, at + count);
                }
            }
            starts[partitions] = at;
            WorkGroup.For(0, chunks, threads, c =>
            {
                int* next = counts + (long)c * stride;
                Each(c, (hashes, valid, start, rows) =>
                {
                    for (int i = 0; i < rows; i++)
                    {
                        if (valid != null && (valid[i >> 6] >> (i & 63) & 1) == 0) continue;
                        ulong hash = hashes[i];
                        Entry* entry = entries + next[bits == 0 ? 0 : hash >> (64 - bits)]++;
                        entry->Hash = hash;
                        entry->Row = start + i;
                    }
                });
            });
            return at;
        }
        finally
        {
            NativeMemoryPool.Free(counts);
        }
    }

    private delegate void HashedBlock(ulong* hashes, ulong* valid, int start, int rows);

    // The rows of a chunk, hashed a few at a time; `valid` null: each has a key.
    private void Each(int chunk, HashedBlock body)
    {
        ulong* hashes = Allocate<ulong>(HashedRows + Masks.Words(HashedRows)), valid = hashes + HashedRows;
        try
        {
            for (long at = (long)chunk * ChunkRows, end = Math.Min(_length, at + ChunkRows); at < end; at += HashedRows)
            {
                int start = (int)at, rows = (int)Math.Min(HashedRows, end - at);
                _keys.Hash(_build, start, new(hashes, rows));
                bool some = _keys.LeavesNullsOut && JoinKeys.Valid(_build, start, rows, new(valid, Masks.Words(rows)));
                body(hashes, some ? valid : null, start, rows);
            }
        }
        finally
        {
            NativeMemoryPool.Free(hashes);
        }
    }

    /// <summary>Each key into a slot, with its first row and the count of its rows; the distinct keys, or -1 when a range is full.</summary>
    private int Fill(Entry* entries, int* starts, int bits, int slotBits, int threads)
    {
        NativeMemoryPool.Free(_slots);
        _slots = null;
        _slots = Allocate<Slot>(1L << slotBits);
        _slotShift = 64 - slotBits;
        int region = 1 << (slotBits - bits), distinct = 0;
        _regionMask = region - 1;
        bool full = false;
        WorkGroup.For(0, 1 << bits, threads, p =>
        {
            int keys = Volatile.Read(ref full) ? -1 : FillRange(entries + starts[p], entries + starts[p + 1], p, bits, region);
            if (keys < 0) Volatile.Write(ref full, true);
            else Interlocked.Add(ref distinct, keys);
        });
        return full ? -1 : distinct;
    }

    private int FillRange(Entry* from, Entry* to, int partition, int bits, int region)
    {
        Slot* slots = _slots + (long)partition * region;
        new Span<Slot>(slots, region).Clear();
        int filterWords = 1 << (64 - _filterShift - bits);
        ulong* filter = _filter;
        new Span<ulong>(filter + (long)partition * filterWords, filterWords).Clear();
        for (Entry* e = from; e < to; e++) filter[e->Hash >> _filterShift] |= FilterBits(e->Hash);
        int distinct = 0;
        for (Entry* e = from; e < to; e++)
        {
            Slot* slot = slots + Place(slots, e);
            if (slot->Count++ > 0) continue;
            (slot->Hash, slot->Row) = (e->Hash, e->Row);
            // One stays free: a search ends there.
            if (++distinct == region) return -1;
        }
        return distinct;
    }

    // The slot of an entry's key in its range, or the free one it goes to.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int Place(Slot* slots, Entry* e)
    {
        for (int at = (int)(e->Hash >> _slotShift) & _regionMask; ; at = (at + 1) & _regionMask)
        {
            if (slots[at].Count == 0 || slots[at].Hash == e->Hash && (_keys.IsExact || IsSame(slots[at].Row, _build, e->Row))) return at;
        }
    }

    private bool IsSame(int row, ReadOnlySpan<BatchKey> others, int other)
    {
        byte same;
        JoinKeys.Compare(_build, &row, others, &other, 1, &same);
        return same != 0;
    }

    /// <summary>The rows of a partition's keys side by side in <see cref="_rows"/>, and each slot told where its own start.</summary>
    private void List(Entry* entries, int from, int to, int partition)
    {
        int region = _regionMask + 1;
        Slot* slots = _slots + (long)partition * region;
        int* next = Allocate<int>(region);
        try
        {
            int at = from;
            for (int s = 0; s < region; s++)
            {
                next[s] = at;
                at += slots[s].Count;
            }
            // The slots still have the first row of each key, which other keys are told from.
            for (int e = from; e < to; e++) _rows[next[Place(slots, entries + e)]++] = entries[e].Row;
            for (int s = 0; s < region; s++) slots[s].Row = next[s] - slots[s].Count;
        }
        finally
        {
            NativeMemoryPool.Free(next);
        }
    }

    private void ListNulls(int from, int count)
    {
        (_nullRow, _nullCount) = (from, count);
        Span<ulong> valid = stackalloc ulong[Masks.Words(HashedRows)];
        for (long at = 0; at < _length; at += HashedRows)
        {
            int start = (int)at, rows = (int)Math.Min(HashedRows, _length - at);
            Span<ulong> words = valid[..Masks.Words(rows)];
            if (!JoinKeys.Valid(_build, start, rows, words)) continue;
            for (int i = Masks.NextClear(words, 0, rows); i < rows; i = Masks.NextClear(words, i + 1, rows))
            {
                if (IsUnique) _nullRow = start + i;
                else _rows[from++] = start + i;
            }
        }
    }

    // Three of a word's bits, by bits of the hash that choose neither the word nor, but for the largest tables, the slot.
    private static ulong FilterBits(ulong hash) => 1UL << (int)(hash & 63) | 1UL << (int)(hash >> 6 & 63) | 1UL << (int)(hash >> 12 & 63);

    // ---------------------------------------------------------------------------------------------------------------
    // Searching

    /// <summary>What a thread remembers from one search to the next: whether the filter pays.</summary>
    public struct Memory
    {
        /// <summary>The share of the last rows that the filter let pass, or that were found.</summary>
        public float Passing;
    }

    /// <summary>
    /// For each of <paramref name="length"/> rows how many rows of the table have its key (<paramref name="counts"/>), and
    /// where they are (<paramref name="firsts"/>, where there are any): the first's place in <see cref="RowsOfKeys"/>, the
    /// others behind it; or the row itself (<see cref="IsUnique"/>).
    /// </summary>
    /// <param name="columns">The key columns, of the build side's types.</param>
    /// <param name="length">Their rows.</param>
    /// <param name="wanted">The rows to look for, as a mask (empty: all); the others count 0.</param>
    /// <param name="memory">The calling thread's.</param>
    /// <param name="scratch">Memory for the search.</param>
    /// <param name="firsts">As many as rows.</param>
    /// <param name="counts">As many as rows.</param>
    public void Find(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> wanted, ref Memory memory, BlockScratch scratch, int* firsts, int* counts)
    {
        if (Rows == 0 || length == 0)
        {
            new Span<int>(counts, length).Clear();
            return;
        }
        if (_places is not null)
        {
            _places.Find(BlockKernels.Flatten(columns[0], columns[0].Storage, scratch), wanted, firsts, counts);
            return;
        }
        Span<BatchKey> probe = scratch.Rent<BatchKey>(_keys.Count);
        _keys.Prepare(columns, probe, scratch);
        ulong* hashes = scratch.RentPointer<ulong>(length);
        _keys.Hash(probe, 0, new(hashes, length));
        int words = Masks.Words(length);
        Span<ulong> valid = scratch.Rent<ulong>(words);
        bool nulls = _keys.LeavesNullsOut && JoinKeys.Valid(probe, 0, length, valid), all = wanted.IsEmpty;
        int* rows = null; // those looked for, when not all are
        int count = length;
        if (nulls || !all)
        {
            new Span<int>(counts, length).Clear();
            if (_nullCount > 0 && nulls)
            {
                for (int i = Masks.NextClear(valid, 0, length); i < length; i = Masks.NextClear(valid, i + 1, length))
                {
                    if (all || (wanted[i >> 6] >> (i & 63) & 1) != 0) (firsts[i], counts[i]) = (_nullRow, _nullCount);
                }
            }
            rows = scratch.RentPointer<int>(length);
            count = 0;
            for (int w = 0; w < words; w++)
            {
                ulong word = (all ? w == words - 1 ? Masks.LastWord(length) : ulong.MaxValue : wanted[w]) & (nulls ? valid[w] : ulong.MaxValue);
                for (; word != 0; word &= word - 1)
                {
                    int row = (w << 6) + BitOperations.TrailingZeroCount(word);
                    hashes[count] = hashes[row];
                    rows[count++] = row;
                }
            }
        }
        Search search = new(scratch);
        for (int at = 0; at < count; at += Step)
        {
            FindSome(probe, hashes + at, rows == null ? null : rows + at, at, Math.Min(Step, count - at), ref memory, search, firsts, counts);
        }
    }

    /// <summary>
    /// The build side's rows whose key is marked, into <paramref name="rows"/>, a mask of all of them: <paramref name="marks"/>
    /// has a byte for each, set where <see cref="Find"/> gave a row found its first place.
    /// </summary>
    public void Marked(byte* marks, Span<ulong> rows)
    {
        if (IsUnique)
        {
            MarkedRows(marks, _length, rows);
            return;
        }
        rows.Clear();
        if (_places is not null)
        {
            _places.Marked(marks, _rows, rows);
            return;
        }
        for (long s = 0, slots = 1L << (64 - _slotShift); s < slots; s++) Mark(_slots[s].Row, _slots[s].Count, rows);
        Mark(_nullRow, _nullCount, rows);

        void Mark(int first, int count, Span<ulong> rows)
        {
            if (count == 0 || marks[first] == 0) return;
            for (int k = first; k < first + count; k++) rows[_rows[k] >> 6] |= 1UL << (_rows[k] & 63);
        }
    }

    /// <summary>The rows whose own byte is set, of <paramref name="length"/>, as a mask.</summary>
    public static void MarkedRows(byte* marks, int length, Span<ulong> rows)
    {
        rows.Clear();
        for (int row = 0; row < length; row++) rows[row >> 6] |= (ulong)JoinKeys.One(marks[row] != 0) << (row & 63);
    }

    // The memory of a search of a few rows.
    private readonly struct Search(BlockScratch scratch)
    {
        public readonly ulong* Words = scratch.RentPointer<ulong>(Step);
        public readonly ulong* Hashes = scratch.RentPointer<ulong>(Step);
        public readonly int* Rows = scratch.RentPointer<int>(Step);
        public readonly int* Firsts = scratch.RentPointer<int>(Step);
        public readonly int* Counts = scratch.RentPointer<int>(Step);
        public readonly int* Walking = scratch.RentPointer<int>(Step);
        public readonly int* Places = scratch.RentPointer<int>(Step);
        public readonly byte* Same = scratch.RentPointer<byte>(Step);
    }

    // `rows` null: the rows are those from `first` on.
    private void FindSome(ReadOnlySpan<BatchKey> probe, ulong* hashes, int* rows, int first, int count, ref Memory memory, in Search s, int* firsts, int* counts)
    {
        int asked = count;
        bool filtered = memory.Passing < FilterBelow;
        if (filtered)
        {
            ulong* words = s.Words, filter = _filter;
            int shift = _filterShift, passed = 0;
            for (int i = 0; i < count; i++) words[i] = filter[hashes[i] >> shift];
            if (rows == null) new Span<int>(counts + first, count).Clear();
            for (int i = 0; i < count; i++)
            {
                ulong hash = hashes[i], bits = FilterBits(hash);
                s.Hashes[passed] = hash;
                s.Rows[passed] = rows == null ? first + i : rows[i];
                passed += JoinKeys.One((words[i] & bits) == bits);
            }
            memory.Passing = passed / (float)count;
            hashes = s.Hashes;
            rows = s.Rows;
            count = passed;
        }
        // Straight into the results where every row is looked for.
        int* found = rows == null ? firsts + first : s.Firsts, counted = rows == null ? counts + first : s.Counts;
        Slots(hashes, count, s, found, counted);
        if (!_keys.IsExact) Confirm(probe, hashes, rows, first, count, s, found, counted);
        if (rows != null)
        {
            for (int i = 0; i < count; i++)
            {
                firsts[rows[i]] = found[i];
                counts[rows[i]] = counted[i];
            }
        }
        if (filtered) return;
        int hits = 0;
        for (int i = 0; i < count; i++) hits += JoinKeys.One(counted[i] != 0);
        memory.Passing = hits / (float)asked;
    }

    /// <summary>The slot of each hash: loads, then choices; those that met another hash walk on together, a slot at a time.</summary>
    private void Slots(ulong* hashes, int count, in Search s, int* found, int* counted)
    {
        Slot* slots = _slots;
        ulong* seen = s.Words;
        int* walking = s.Walking, places = s.Places;
        int shift = _slotShift, mask = _regionMask, left = 0;
        for (int i = 0; i < count; i++)
        {
            Slot* slot = slots + (hashes[i] >> shift);
            seen[i] = slot->Hash;
            found[i] = slot->Row;
            counted[i] = slot->Count;
        }
        for (int i = 0; i < count; i++)
        {
            int hit = JoinKeys.One(seen[i] == hashes[i]), rows = counted[i];
            counted[i] = rows & -hit; // a free slot counts 0
            walking[left] = i;
            left += (hit ^ 1) & JoinKeys.One(rows != 0);
        }
        for (int w = 0; w < left; w++) places[w] = (int)(hashes[walking[w]] >> shift);
        while (left > 0)
        {
            int still = 0;
            for (int w = 0; w < left; w++)
            {
                int i = walking[w], place = places[w] & ~mask | (places[w] + 1) & mask;
                Slot* slot = slots + (uint)place; // 32 bits of place in the largest table
                int hit = JoinKeys.One(slot->Hash == hashes[i]), rows = slot->Count;
                found[i] = slot->Row;
                counted[i] = rows & -hit;
                walking[still] = i;
                places[still] = place;
                still += (hit ^ 1) & JoinKeys.One(rows != 0);
            }
            left = still;
        }
    }

    /// <summary>Of the rows found by their hash those whose key is another: they look on for their own, which has the same hash if it is there.</summary>
    private void Confirm(ReadOnlySpan<BatchKey> probe, ulong* hashes, int* rows, int first, int count, in Search s, int* found, int* counted)
    {
        int* hits = s.Walking, ofBuild = s.Places, ofProbe = stackalloc int[Step]; // 1 KB, written before it is read
        int pairs = 0;
        for (int i = 0; i < count; i++)
        {
            hits[pairs] = i;
            pairs += JoinKeys.One(counted[i] != 0);
        }
        if (IsUnique) for (int p = 0; p < pairs; p++) ofBuild[p] = found[hits[p]];
        else for (int p = 0; p < pairs; p++) ofBuild[p] = _rows[found[hits[p]]];
        for (int p = 0; p < pairs; p++) ofProbe[p] = rows == null ? first + hits[p] : rows[hits[p]];
        JoinKeys.Compare(_build, ofBuild, probe, ofProbe, pairs, s.Same);
        for (int p = 0; p < pairs; p++)
        {
            if (s.Same[p] != 0) continue;
            int i = hits[p], place = (int)(hashes[i] >> _slotShift);
            while (true)
            {
                Slot* slot = _slots + (uint)place;
                (found[i], counted[i]) = (slot->Row, slot->Count);
                if (slot->Count == 0 || slot->Hash == hashes[i] && IsSame(IsUnique ? slot->Row : _rows[slot->Row], probe, ofProbe[p])) break;
                place = place & ~_regionMask | (place + 1) & _regionMask;
            }
        }
    }

    /// <summary>The bytes it holds, beside the rows it is of.</summary>
    public long Bytes => (_places?.Bytes ?? 0) + NativeMemoryPool.HeldBy(_slots) + NativeMemoryPool.HeldBy(_filter) + NativeMemoryPool.HeldBy(_rows);

    public void Dispose()
    {
        _places?.Dispose();
        foreach (var (_, marks) in _marks ?? []) marks?.Dispose();
        _marks = null;
        NativeMemoryPool.Free(_slots);
        NativeMemoryPool.Free(_filter);
        NativeMemoryPool.Free(_rows);
        _slots = null;
        _filter = null;
        _rows = null;
        Rows = 0;
    }
}
