using System.Numerics;
using System.Runtime.InteropServices;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// Rows whose values lie side by side, a row behind another, for whoever reads them in an order of its own: the values of a row then come
/// with one or a few cache lines, where of columns each costs one.
/// </summary>
/// <remarks>
/// A row has the same bytes as every other: its values, the widest first, a boolean as a byte, a view as it is, and a byte for each column with nulls, which
/// says whether the value is there. The bytes of long strings stay where they are; who holds them is held.
/// </remarks>
internal sealed unsafe class InterleavedRows : IDisposable
{
    /// <summary>The rows worked on at a time: what they take must stay in a thread's own cache.</summary>
    private const int StepRows = 256;

    /// <summary>The rows a thread lays out at a time.</summary>
    private const int ChunkRows = 16384;

    /// <summary>With fewer columns the lines saved are not worth writing every row once more.</summary>
    private const int LeastColumns = 3;

    /// <summary>The bytes of rows from which it is worth it: far fewer stay in the cache, in columns too.</summary>
    internal static long LeastBytes { get; set; } = 16L << 20; // tests lower it

    private readonly struct Place(ColumnBlock block, int at, int validAt)
    {
        /// <summary>What a block taken has of its column's: how it is stored, and its data buffers.</summary>
        public readonly ColumnBlock Block = block;

        /// <summary>Where in a row its value lies.</summary>
        public readonly int At = at;

        /// <summary>And whether it is there; -1: it always is.</summary>
        public readonly int ValidAt = validAt;
    }

    private readonly Place[] _places;
    private readonly int _width;
    private byte* _rows;
    private readonly BlockScratch _lasting = new(); // the tables of data buffers
    private readonly List<GCHandle> _owners = []; // of the data buffers, each with a reference

    /// <summary>
    /// Whether rows of such columns are worth laying out for <paramref name="taken"/> of them to be taken once, if those lie scattered (<see cref="AreScattered"/>): not
    /// for a few of them, few columns, or what fits into the cache.
    /// </summary>
    /// <param name="columns">How the columns are stored.</param>
    /// <param name="rows">Their rows.</param>
    /// <param name="taken">How many will be taken.</param>
    public static bool MayPay(ReadOnlySpan<StorageType> columns, long rows, long taken)
    {
        int values = 0;
        long width = 0;
        foreach (StorageType storage in columns)
        {
            if (storage == StorageType.Null) continue;
            if (storage == StorageType.FixedBytes) return false; // their views lie in the columns' own memory
            if (StorageTypes.IsNested(storage)) return false; // lists and structs are not rows of one width: taken from their batch
            values++;
            width += SizeOf(storage);
        }
        return values >= LeastColumns && taken >= rows / 2 && width * taken >= LeastBytes;
    }

    /// <summary>Whether rows taken in this order mostly lie far from the one before: else columns are read as they lie.</summary>
    public static bool AreScattered(ReadOnlySpan<int> order)
    {
        const int Asked = 1024, Near = 8; // rows apart, where values of eight bytes share a line
        int step = Math.Max(1, (order.Length - 1) / Asked), asked = 0, far = 0;
        for (int i = 0; i + 1 < order.Length; i += step, asked++)
        {
            if (Math.Abs((long)order[i + 1] - order[i]) > Near) far++;
        }
        return far > asked / 2;
    }

    /// <summary>The columns of some rows, whole and flat (or nulls); long strings held by someone (<see cref="BytesBuffer.Owner"/>).</summary>
    internal readonly record struct Piece(ColumnBlock[] Columns, int Rows);

    /// <param name="pieces">The rows, one piece behind another, each of the same columns. Their memory is not needed any more after this, but for that of long strings, which is held.</param>
    /// <param name="threads">The threads that lay them out.</param>
    /// <exception cref="ArgumentException">Long strings of a column are held by no one.</exception>
    public InterleavedRows(IReadOnlyList<Piece> pieces, int threads)
    {
        int columns = pieces[0].Columns.Length;
        _places = new Place[columns];
        try
        {
            foreach (int c in Enumerable.Range(0, columns).OrderByDescending(c => SizeOf(StorageOf(c))))
            {
                _places[c] = new(ColumnBlock.Flat(StorageOf(c), null, null, 0), _width, -1);
                _width += SizeOf(StorageOf(c));
            }
            for (int c = 0; c < columns; c++)
            {
                if (_places[c].Block.Storage != StorageType.Null && pieces.Any(p => p.Columns[c].Valid != null || p.Columns[c].Storage == StorageType.Null)) _places[c] = new(_places[c].Block, _places[c].At, _width++);
            }
            int[]?[][] numbers = Hold(pieces);
            List<(int Piece, int Start, long Row)> chunks = [];
            long rows = 0;
            for (int p = 0; p < pieces.Count; p++)
            {
                for (int start = 0; start < pieces[p].Rows; start += ChunkRows) chunks.Add((p, start, rows + start));
                rows += pieces[p].Rows;
            }
            _rows = NativeMemoryPool.Alloc(Math.Max(1, rows * _width));
            WorkGroup.For(0, chunks.Count, threads, chunk =>
            {
                var (p, start, row) = chunks[chunk];
                for (int done = 0, count = Math.Min(ChunkRows, pieces[p].Rows - start); done < count; done += StepRows) Put(pieces[p].Columns, numbers[p], start + done, Math.Min(StepRows, count - done), _rows + (row + done) * _width);
            });
        }
        catch
        {
            Dispose();
            throw;
        }

        // A piece may have a column as nulls.
        StorageType StorageOf(int column) => pieces.Select(p => p.Columns[column].Storage).FirstOrDefault(static s => s != StorageType.Null);
    }

    // One table of data buffers for each column; by piece and column the numbers in it of the piece's own (null: the same).
    private int[]?[][] Hold(IReadOnlyList<Piece> pieces)
    {
        int[]?[][] numbers = [.. pieces.Select(static p => new int[]?[p.Columns.Length])];
        for (int c = 0; c < _places.Length; c++)
        {
            if (_places[c].Block.Storage != StorageType.Views) continue;
            List<BytesBuffer> all = [];
            Dictionary<nint, int> known = [];
            for (int p = 0; p < pieces.Count; p++)
            {
                ReadOnlySpan<BytesBuffer> own = pieces[p].Columns[c].DataBuffers;
                int[] numbersOf = new int[own.Length];
                bool same = true;
                for (int b = 0; b < own.Length; b++)
                {
                    BytesBuffer buffer = own[b];
                    // Pieces share the buffers of a batch they come from.
                    if (!known.TryGetValue((nint)buffer.Pointer, out int number) || all[number].Length < buffer.Length)
                    {
                        nint owner = buffer.Length == 0 ? 0 : Hold(buffer.Owner ?? throw new ArgumentException($"The strings of column {c} are held by no one.", nameof(pieces)));
                        known[(nint)buffer.Pointer] = number = all.Count;
                        all.Add(new(buffer.Pointer, buffer.Length, owner));
                    }
                    numbersOf[b] = number;
                    same &= number == b;
                }
                if (!same) numbers[p][c] = numbersOf;
            }
            ColumnBlock block = _places[c].Block;
            block.Buffers = _lasting.RentPointer<BytesBuffer>(all.Count);
            block.BufferCount = all.Count;
            CollectionsMarshal.AsSpan(all).CopyTo(new(block.Buffers, all.Count));
            _places[c] = new(block, _places[c].At, _places[c].ValidAt);
        }
        return numbers;
    }

    private nint Hold(NativeMemoryOwner owner)
    {
        foreach (GCHandle known in _owners)
        {
            if (known.Target == owner) return GCHandle.ToIntPtr(known);
        }
        _owners.Add(GCHandle.Alloc(owner));
        owner.AddBuffer();
        return GCHandle.ToIntPtr(_owners[^1]);
    }

    private static int SizeOf(StorageType storage) => storage == StorageType.Bit ? 1 : StorageTypes.Size(storage);

    private void Put(ColumnBlock[] columns, int[]?[] numbers, int start, int count, byte* rows)
    {
        for (int c = 0; c < columns.Length; c++)
        {
            ref readonly ColumnBlock column = ref columns[c];
            ref readonly Place place = ref _places[c];
            if (place.Block.Storage == StorageType.Null) continue;
            byte* to = rows + place.At;
            if (column.Storage == StorageType.Null)
            {
                // Null rows hold a zero.
                int size = SizeOf(place.Block.Storage);
                for (int i = 0; i < count; i++)
                {
                    new Span<byte>(to + (long)i * _width, size).Clear();
                    rows[(long)i * _width + place.ValidAt] = 0;
                }
                continue;
            }
            if (column.Storage == StorageType.Bit) PutBits((ulong*)column.Values, start, count, to);
            else if (numbers[c] is { } own) PutViews((Int128*)column.Values + start, own, count, to);
            else switch (StorageTypes.Size(column.Storage))
            {
                case 1: Put((byte*)column.Values + start, count, to); break;
                case 2: Put((ushort*)column.Values + start, count, to); break;
                case 4: Put((uint*)column.Values + start, count, to); break;
                case 8: Put((ulong*)column.Values + start, count, to); break;
                default: Put((Int128*)column.Values + start, count, to); break;
            }
            if (place.ValidAt < 0) continue;
            if (column.Valid != null) PutBits(column.Valid, start, count, rows + place.ValidAt);
            else for (int i = 0; i < count; i++) rows[(long)i * _width + place.ValidAt] = 1;
        }
    }

    // Views, the long ones with the numbers their buffers have here. That of a null row may name any buffer.
    private void PutViews(Int128* views, int[] numbers, int count, byte* to)
    {
        for (int i = 0; i < count; i++, to += _width)
        {
            ulong low = *(ulong*)(views + i), high = *((ulong*)(views + i) + 1);
            if ((uint)low > BytesTests.MaxInline) high = (uint)high < (uint)numbers.Length ? high & 0xFFFF_FFFF_0000_0000 | (uint)numbers[(int)high] : high;
            *(ulong*)to = low;
            *(ulong*)(to + 8) = high;
        }
    }

    private void Put<T>(T* values, int count, byte* to) where T : unmanaged
    {
        for (int i = 0; i < count; i++, to += _width) *(T*)to = values[i];
    }

    private void PutBits(ulong* bits, int start, int count, byte* to)
    {
        for (int row = start, end = start + count; row < end; row++, to += _width) *to = (byte)(bits[row >> 6] >> (row & 63) & 1);
    }

    /// <summary>The rows <paramref name="rows"/> names, <paramref name="count"/> of them, of the columns <paramref name="columns"/>: a flat block of each (or of nulls) into <paramref name="blocks"/>, over <paramref name="scratch"/>. They are not checked. From any thread.</summary>
    public void Take(ReadOnlySpan<int> columns, int* rows, int count, BlockScratch scratch, Span<ColumnBlock> blocks)
    {
        for (int c = 0; c < columns.Length; c++)
        {
            ref readonly Place place = ref _places[columns[c]];
            ref ColumnBlock block = ref blocks[c];
            block = place.Block;
            block.Length = count;
            if (block.Storage == StorageType.Null) continue;
            block.Values = block.Storage == StorageType.Bit ? scratch.RentPointer<ulong>(Masks.Words(count)) : scratch.RentPointer<byte>(count * StorageTypes.Size(block.Storage));
            if (place.ValidAt >= 0) block.Valid = scratch.RentPointer<ulong>(Masks.Words(count));
        }
        byte** at = (byte**)scratch.RentPointer<nint>(StepRows);
        for (int start = 0; start < count; start += StepRows)
        {
            int length = Math.Min(StepRows, count - start);
            for (int i = 0; i < length; i++) at[i] = _rows + (long)rows[start + i] * _width;
            Touch(at, length, _width);
            for (int c = 0; c < columns.Length; c++)
            {
                ref readonly Place place = ref _places[columns[c]];
                ref readonly ColumnBlock block = ref blocks[c];
                if (block.Storage == StorageType.Null) continue;
                if (block.Storage == StorageType.Bit) TakeBits(at, place.At, length, (ulong*)block.Values + (start >> 6));
                else switch (StorageTypes.Size(block.Storage))
                {
                    case 1: Take(at, place.At, length, (byte*)block.Values + start); break;
                    case 2: Take(at, place.At, length, (ushort*)block.Values + start); break;
                    case 4: Take(at, place.At, length, (uint*)block.Values + start); break;
                    case 8: Take(at, place.At, length, (ulong*)block.Values + start); break;
                    default: Take(at, place.At, length, (Int128*)block.Values + start); break;
                }
                if (place.ValidAt >= 0) TakeBits(at, place.ValidAt, length, block.Valid + (start >> 6));
            }
        }
        for (int c = 0; c < columns.Length; c++)
        {
            if (blocks[c].Valid != null && Masks.IsFull(new(blocks[c].Valid, Masks.Words(count)), count)) blocks[c].Valid = null;
        }
    }

    // A loop that does nothing else waits for many rows at a time.
    private static void Touch(byte** at, int count, int width)
    {
        int sum = 0;
        for (int i = 0; i < count; i++) sum += *at[i];
        for (int line = 64; line < width; line += 64)
        {
            for (int i = 0; i < count; i++) sum += at[i][line];
        }
        Volatile.Write(ref s_touched, sum);
    }

    [ThreadStatic]
    private static int s_touched;

    private static void Take<T>(byte** rows, int at, int count, T* to) where T : unmanaged
    {
        for (int i = 0; i < count; i++) to[i] = *(T*)(rows[i] + at);
    }

    private static void TakeBits(byte** rows, int at, int count, ulong* bits)
    {
        for (int start = 0; start < count; start += 64)
        {
            ulong word = 0;
            for (int i = 0, length = Math.Min(64, count - start); i < length; i++) word |= (ulong)rows[start + i][at] << i;
            bits[start >> 6] = word;
        }
    }

    public void Dispose()
    {
        NativeMemoryPool.Free(_rows);
        _rows = null;
        foreach (GCHandle owner in _owners)
        {
            ((NativeMemoryOwner)owner.Target!).Release();
            owner.Free();
        }
        _owners.Clear();
        _lasting.Dispose();
    }
}
