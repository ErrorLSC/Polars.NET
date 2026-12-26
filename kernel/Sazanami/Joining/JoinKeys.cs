using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;

namespace Kaminari.Sazanami.Joining;

/// <summary>
/// How the keys of a join are hashed and compared: as grouping keys are (<see cref="BatchKey"/>: one NaN, -0.0 as 0.0,
/// strings by their bytes). Keys of up to 64 bits in all are <see cref="IsExact"/>: their hash is a bijection of them, so
/// that equal hashes are equal keys. The columns are flat blocks, read by row.
/// </summary>
internal sealed unsafe class JoinKeys
{
    private readonly KeyKind[] _kinds;
    private readonly int[] _shifts; // of exact keys: where each column's value starts in the code

    /// <param name="types">The type of each key column, on both sides.</param>
    /// <param name="nullsEqual">Whether a null matches a null; else a key with one matches nothing.</param>
    public JoinKeys(ReadOnlySpan<IArrowType> types, bool nullsEqual)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(types.Length, 1, nameof(types));
        NullsEqual = nullsEqual;
        _kinds = new KeyKind[types.Length];
        _shifts = new int[types.Length];
        int bits = 0;
        for (int c = 0; c < types.Length; c++)
        {
            // Blocks hold binaries of every width as views.
            KeyKind kind = _kinds[c] = ValueTypes.IsBytes(types[c]) ? KeyKind.Bytes : KeyKinds.Of(types[c], out _);
            _shifts[c] = bits;
            bits += Bits(kind);
        }
        // A null has no place beside the values of other columns: it is hashed, and compared.
        IsExact = bits <= 64 && (!nullsEqual || types.Length == 1);

        static int Bits(KeyKind kind) => kind switch
        {
            KeyKind.Null => 0,
            KeyKind.Bool or KeyKind.Fixed8 => 8,
            KeyKind.Fixed16 or KeyKind.Float16 => 16,
            KeyKind.Fixed32 or KeyKind.Float32 => 32,
            KeyKind.Fixed64 or KeyKind.Float64 => 64,
            _ => 128,
        };
    }

    public int Count => _kinds.Length;

    public bool NullsEqual { get; }

    /// <summary>Whether equal hashes are equal keys. A key with a null has no such hash.</summary>
    public bool IsExact { get; }

    /// <summary>Whether rows with a null key are none of those hashed: <see cref="Valid"/> tells them.</summary>
    public bool LeavesNullsOut => !NullsEqual || IsExact;

    /// <summary>Points <paramref name="keys"/> at the columns, which <paramref name="scratch"/> flattens where they are not flat.</summary>
    public void Prepare(ReadOnlySpan<ColumnBlock> columns, Span<BatchKey> keys, BlockScratch scratch)
    {
        if (columns.Length != Count) throw new ArgumentException($"{columns.Length} key columns; the join has {Count}.", nameof(columns));
        for (int c = 0; c < columns.Length; c++)
        {
            ColumnBlock flat = BlockKernels.Flatten(columns[c], columns[c].Storage, scratch);
            // A side may give a column of any type as nulls.
            BatchKey.Prepare(ref keys[c], flat, flat.Storage == StorageType.Null ? KeyKind.Null : _kinds[c]);
        }
    }

    /// <summary>The rows from <paramref name="start"/> (a multiple of 64) whose key has no null, as a mask; false when all are.</summary>
    public static bool Valid(ReadOnlySpan<BatchKey> keys, int start, int length, Span<ulong> valid)
    {
        bool some = false;
        foreach (ref readonly BatchKey key in keys)
        {
            if (key.Kind == KeyKind.Null)
            {
                valid.Clear();
                return true;
            }
            if (key.RowValidity == null) continue;
            var words = new ReadOnlySpan<ulong>((ulong*)key.RowValidity + (start >> 6), valid.Length);
            if (some) Masks.And(valid, words);
            else words.CopyTo(valid);
            some = true;
        }
        if (!some) return false;
        if (valid.Length > 0) valid[^1] &= Masks.LastWord(length);
        return !Masks.IsFull(valid, length);
    }

    /// <summary>The hashes of the keys of <paramref name="hashes"/>' rows from <paramref name="start"/> on (of a key with a null: any, where nulls are left out).</summary>
    public void Hash(ReadOnlySpan<BatchKey> keys, int start, Span<ulong> hashes)
    {
        if (!IsExact) hashes.Fill(KeyGroups.Seed);
        for (int c = 0; c < keys.Length; c++)
        {
            ref readonly BatchKey key = ref keys[c];
            int shift = _shifts[c];
            switch (key.Kind)
            {
                case KeyKind.Null when IsExact:
                    if (c == 0) hashes.Clear();
                    break;
                case KeyKind.Null: Fold<Fixed8Reader>(key, start, hashes, c, shift); break; // never read: every row is null
                case KeyKind.Fixed8: Fold<Fixed8Reader>(key, start, hashes, c, shift); break;
                case KeyKind.Fixed16: Fold<Fixed16Reader>(key, start, hashes, c, shift); break;
                case KeyKind.Fixed32: Fold<Fixed32Reader>(key, start, hashes, c, shift); break;
                case KeyKind.Fixed64: Fold<Fixed64Reader>(key, start, hashes, c, shift); break;
                case KeyKind.Fixed128: Fold<Fixed128Reader>(key, start, hashes, c, shift); break;
                case KeyKind.Bytes: Fold<ViewReader>(key, start, hashes, c, shift); break;
                case KeyKind.Nested: Fold<NestedReader>(key, start, hashes, c, shift); break;
                default: Fold<NormalizedReader>(key, start, hashes, c, shift); break; // booleans and floats
            }
        }
        for (int i = 0; i < hashes.Length; i++) hashes[i] = Mix(hashes[i]);
    }

    // One column's values into the codes (exact), or their hashes into the hashes.
    private void Fold<TReader>(in BatchKey key, int start, Span<ulong> hashes, int column, int shift) where TReader : struct, IKeyReader
    {
        if (IsExact && column == 0 && key.Plain)
        {
            for (int i = 0; i < hashes.Length; i++)
            {
                TReader.Read(in key, start + i, out ulong value);
                hashes[i] = value;
            }
            return;
        }
        if (IsExact)
        {
            if (column == 0) hashes.Clear();
            for (int i = 0; i < hashes.Length; i++)
            {
                if (key.Resolve(start + i) < 0) continue;
                TReader.Read(in key, start + i, out ulong value);
                hashes[i] |= value << shift;
            }
            return;
        }
        for (int i = 0; i < hashes.Length; i++)
        {
            ulong value = KeyGroups.NullHash;
            if (key.Resolve(start + i) >= 0) TReader.Read(in key, start + i, out value);
            hashes[i] = KeyGroups.Fold(hashes[i], value);
        }
    }

    // Two odd multiplications and a shift between them: a bijection whose top bits depend on every bit.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong Mix(ulong code)
    {
        code *= 0x9E37_79B9_7F4A_7C15UL;
        code ^= code >> 32;
        return code * 0xD6E8_FEB8_6659_FD93UL;
    }

    /// <summary>For each pair of rows whether their keys are equal, null to null: into <paramref name="same"/> (1 or 0).</summary>
    public static void Compare(ReadOnlySpan<BatchKey> left, int* leftRows, ReadOnlySpan<BatchKey> right, int* rightRows, int count, byte* same)
    {
        new Span<byte>(same, count).Fill(1);
        for (int c = 0; c < left.Length; c++)
        {
            ref readonly BatchKey a = ref left[c], b = ref right[c];
            if (a.Kind == KeyKind.Null || b.Kind == KeyKind.Null)
            {
                for (int i = 0; i < count; i++) same[i] &= One(a.Resolve(leftRows[i]) < 0 && b.Resolve(rightRows[i]) < 0);
                continue;
            }
            switch (a.Kind)
            {
                case KeyKind.Fixed8: Values<Fixed8Reader>(a, leftRows, b, rightRows, count, same); break;
                case KeyKind.Fixed16: Values<Fixed16Reader>(a, leftRows, b, rightRows, count, same); break;
                case KeyKind.Fixed32: Values<Fixed32Reader>(a, leftRows, b, rightRows, count, same); break;
                case KeyKind.Fixed64: Values<Fixed64Reader>(a, leftRows, b, rightRows, count, same); break;
                case KeyKind.Fixed128: Values<Fixed128Reader>(a, leftRows, b, rightRows, count, same); break;
                case KeyKind.Bytes:
                    for (int i = 0; i < count; i++)
                    {
                        if (same[i] == 0) continue;
                        int x = a.Resolve(leftRows[i]), y = b.Resolve(rightRows[i]);
                        same[i] = One(x < 0 || y < 0 ? x < 0 && y < 0 : ByteArrayDictionary.Same(a.Bytes(x), b.Bytes(y)));
                    }
                    break;
                case KeyKind.Nested:
                    // Where they lie, on both sides.
                    for (int i = 0; i < count; i++)
                    {
                        if (same[i] != 0) same[i] = One(NestedBlocks.Same(a.Block, leftRows[i], b.Block, rightRows[i]));
                    }
                    break;
                default: Values<NormalizedReader>(a, leftRows, b, rightRows, count, same); break;
            }
        }
    }

    private static void Values<TReader>(in BatchKey a, int* leftRows, in BatchKey b, int* rightRows, int count, byte* same) where TReader : struct, IKeyReader
    {
        if (a.Plain && b.Plain)
        {
            for (int i = 0; i < count; i++) same[i] &= One(TReader.Read(in a, leftRows[i], out _) == TReader.Read(in b, rightRows[i], out _));
            return;
        }
        for (int i = 0; i < count; i++)
        {
            int x = a.Resolve(leftRows[i]), y = b.Resolve(rightRows[i]);
            same[i] &= One(x < 0 || y < 0 ? x < 0 && y < 0 : TReader.Read(in a, x, out _) == TReader.Read(in b, y, out _));
        }
    }

    /// <summary>1 for true, without a branch.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static byte One(bool value) => Unsafe.BitCast<bool, byte>(value);
}
