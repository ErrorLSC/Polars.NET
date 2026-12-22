using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Sazanami.Filters;

/// <summary>A test of a string or binary value (unsigned byte order).</summary>
internal interface IBytesTest
{
    bool Test(ReadOnlySpan<byte> value);

    /// <summary>
    /// The outcome decided from a view alone (its length, its first four bytes, or its inline bytes when it has at
    /// most 12), or null when the value's bytes must be read.
    /// </summary>
    bool? FromView(ReadOnlySpan<byte> view);
}

/// <summary>The byte tests of filter leaves on strings and binaries.</summary>
internal static class BytesTests
{
    public const int MaxInline = 12;

    /// <summary>A view's length (bytes 0–3).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int Length(ReadOnlySpan<byte> view) => BinaryPrimitives.ReadInt32LittleEndian(view);

    /// <summary>The first four bytes of a value (zero past its end) as a big-endian number: their order is the bytes' order.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static uint Key(ReadOnlySpan<byte> value)
    {
        if (value.Length >= 4) return BinaryPrimitives.ReadUInt32BigEndian(value);
        uint key = 0;
        for (int i = 0; i < 4; i++) key = key << 8 | (i < value.Length ? value[i] : 0u);
        return key;
    }

    public static bool Holds(CompareOp op, int order) => op switch
    {
        CompareOp.Eq => order == 0,
        CompareOp.NotEq => order != 0,
        CompareOp.Lt => order < 0,
        CompareOp.LtEq => order <= 0,
        CompareOp.Gt => order > 0,
        _ => order >= 0,
    };

    /// <summary>Equality with a value.</summary>
    public readonly struct Equal(byte[] literal) : IBytesTest
    {
        /// <summary>The value tested against.</summary>
        public byte[] Literal => literal;

        public bool Test(ReadOnlySpan<byte> value) => value.SequenceEqual(literal);

        public bool? FromView(ReadOnlySpan<byte> view)
        {
            int length = Length(view);
            if (length != literal.Length) return false;
            if (length <= MaxInline) return view.Slice(4, length).SequenceEqual(literal);
            return view.Slice(4, 4).SequenceEqual(literal.AsSpan(0, 4)) ? null : false;
        }
    }

    /// <summary>An ordering comparison with a value (<see cref="CompareOp"/> other than equality, which <see cref="Equal"/> does faster).</summary>
    public readonly struct Order(CompareOp op, byte[] literal) : IBytesTest
    {
        private readonly uint _key = Key(literal);

        public bool Test(ReadOnlySpan<byte> value) => Holds(op, value.SequenceCompareTo(literal));

        public bool? FromView(ReadOnlySpan<byte> view)
        {
            int length = Length(view);
            if (length <= MaxInline) return Test(view.Slice(4, length));
            // A long value has four real bytes in front: different keys order the values as their bytes do.
            uint key = BinaryPrimitives.ReadUInt32BigEndian(view[4..]);
            return key == _key ? null : Holds(op, key < _key ? -1 : 1);
        }
    }

    /// <summary>The value starts with a prefix.</summary>
    public readonly struct Prefix(byte[] prefix) : IBytesTest
    {
        public bool Test(ReadOnlySpan<byte> value) => value.StartsWith(prefix);

        public bool? FromView(ReadOnlySpan<byte> view)
        {
            int length = Length(view);
            if (length < prefix.Length) return false;
            if (length <= MaxInline) return view.Slice(4, length).StartsWith(prefix);
            int head = Math.Min(4, prefix.Length);
            if (!view.Slice(4, head).SequenceEqual(prefix.AsSpan(0, head))) return false;
            return prefix.Length <= 4 ? true : null;
        }
    }

    /// <summary>The value ends with a suffix.</summary>
    public readonly struct Suffix(byte[] suffix) : IBytesTest
    {
        public bool Test(ReadOnlySpan<byte> value) => value.EndsWith(suffix);

        public bool? FromView(ReadOnlySpan<byte> view)
        {
            int length = Length(view);
            if (length < suffix.Length) return false;
            if (length <= MaxInline) return view.Slice(4, length).EndsWith(suffix);
            return suffix.Length == 0 ? true : null; // the end is in the buffer
        }
    }

    /// <summary>The value holds a pattern (the span search is vectorized).</summary>
    public readonly struct Substring(byte[] pattern) : IBytesTest
    {
        public bool Test(ReadOnlySpan<byte> value) => value.IndexOf(pattern) >= 0;

        public bool? FromView(ReadOnlySpan<byte> view)
        {
            int length = Length(view);
            if (length < pattern.Length) return false;
            if (length <= MaxInline) return view.Slice(4, length).IndexOf(pattern) >= 0;
            if (pattern.Length == 0) return true;
            // Within the first four bytes, or the bytes must be read.
            return pattern.Length <= 4 && view.Slice(4, 4).IndexOf(pattern) >= 0 ? true : null;
        }
    }

    /// <summary>A sequence of pieces (<see cref="FilterNode.Pieces"/>).</summary>
    public readonly struct Pieces(byte[][] parts, bool atStart, bool atEnd, bool inLine) : IBytesTest
    {
        private readonly int _least = parts.Sum(static p => p.Length);

        public bool Test(ReadOnlySpan<byte> value)
        {
            // What the whole does not hold no line of it does.
            if (!Holds(value)) return false;
            if (!inLine) return true;
            while (true)
            {
                int end = value.IndexOf((byte)'\n');
                if (end < 0) return Holds(value);
                if (Holds(value[..end])) return true;
                value = value[(end + 1)..];
            }
        }

        // Each piece where it first comes after the one before: no other place leaves the next ones more.
        private bool Holds(ReadOnlySpan<byte> value)
        {
            if (value.Length < _least) return false;
            ReadOnlySpan<byte[]> left = parts;
            if (atStart)
            {
                if (!value.StartsWith(left[0])) return false;
                value = value[left[0].Length..];
                left = left[1..];
                if (left.IsEmpty) return !atEnd || value.IsEmpty;
            }
            if (atEnd)
            {
                if (!value.EndsWith(left[^1])) return false;
                value = value[..^left[^1].Length];
                left = left[..^1];
            }
            foreach (byte[] piece in left)
            {
                int at = value.IndexOf(piece);
                if (at < 0) return false;
                value = value[(at + piece.Length)..];
            }
            return true;
        }

        public bool? FromView(ReadOnlySpan<byte> view)
        {
            int length = Length(view);
            if (length < _least) return false;
            if (length <= MaxInline) return Test(view.Slice(4, length));
            return atStart && !view.Slice(4, Math.Min(4, parts[0].Length)).SequenceEqual(parts[0].AsSpan(0, Math.Min(4, parts[0].Length))) ? false : null;
        }
    }

    /// <summary>Membership in a set of values, sorted and distinct (a binary search).</summary>
    public readonly struct Member(byte[][] sorted) : IBytesTest
    {
        public bool Test(ReadOnlySpan<byte> value)
        {
            int low = 0, high = sorted.Length - 1;
            while (low <= high)
            {
                int middle = (low + high) >>> 1;
                int order = value.SequenceCompareTo(sorted[middle]);
                if (order == 0) return true;
                if (order < 0) high = middle - 1;
                else low = middle + 1;
            }
            return false;
        }

        public bool? FromView(ReadOnlySpan<byte> view)
        {
            int length = Length(view);
            return length <= MaxInline ? Test(view.Slice(4, length)) : null;
        }
    }
}

/// <summary>
/// String and binary kernels for each Arrow layout: a test per value, written as a row mask. Slots that
/// <c>valid</c> marks null are not read (their bits stay clear); an empty <c>valid</c> marks every slot valid.
/// </summary>
internal static class BinaryKernels
{
    /// <summary>Utf8 / Binary: <paramref name="offsets"/> holds <paramref name="length"/> + 1 offsets into <paramref name="data"/>.</summary>
    public static void Offsets<TTest>(in TTest test, ReadOnlySpan<int> offsets, BytesBuffer data, int length, ReadOnlySpan<ulong> valid, Span<ulong> mask)
        where TTest : struct, IBytesTest
    {
        int words = Masks.Words(length);
        ReadOnlySpan<byte> bytes = data.AsSpan();
        for (int w = 0; w < words; w++)
        {
            int first = w << 6, n = Math.Min(64, length - first);
            ulong slots = valid.IsEmpty ? Masks.LastWord(n) : valid[w], word = 0;
            for (int k = 0; k < n; k++)
            {
                if ((slots >> k & 1) == 0) continue;
                int start = offsets[first + k], end = offsets[first + k + 1];
                if (test.Test(bytes[start..end])) word |= 1UL << k;
            }
            mask[w] = word;
        }
    }

    /// <summary>Utf8View / BinaryView: <paramref name="views"/> holds <paramref name="length"/> 16-byte views over <paramref name="buffers"/>.</summary>
    public static void Views<TTest>(in TTest test, ReadOnlySpan<byte> views, ReadOnlySpan<BytesBuffer> buffers, int length, ReadOnlySpan<ulong> valid,
        Span<ulong> mask)
        where TTest : struct, IBytesTest
    {
        int words = Masks.Words(length);
        for (int w = 0; w < words; w++)
        {
            int first = w << 6, n = Math.Min(64, length - first);
            ulong slots = valid.IsEmpty ? Masks.LastWord(n) : valid[w], word = 0;
            for (int k = 0; k < n; k++)
            {
                if ((slots >> k & 1) == 0) continue;
                ReadOnlySpan<byte> view = views.Slice((first + k) << 4, 16);
                bool holds = test.FromView(view) ?? test.Test(Long(view, buffers));
                if (holds) word |= 1UL << k;
            }
            mask[w] = word;
        }
    }

    /// <summary>
    /// Utf8View / BinaryView equality with <paramref name="literal"/>, a vector compare per view: a view's length and
    /// inline bytes (a value of at most 12 bytes), or its length and first four bytes (a longer one, whose bytes are
    /// then compared only when those match), against the literal's, the rest of the view masked off (its padding is
    /// not relied on).
    /// </summary>
    public static void ViewsEqual(byte[] literal, ReadOnlySpan<byte> views, ReadOnlySpan<BytesBuffer> buffers, int length, ReadOnlySpan<ulong> valid,
        Span<ulong> mask)
    {
        bool inline = literal.Length <= BytesTests.MaxInline;
        Span<byte> head = stackalloc byte[16], keep = stackalloc byte[16];
        BinaryPrimitives.WriteInt32LittleEndian(head, literal.Length);
        int compared = inline ? literal.Length : 4;
        literal.AsSpan(0, compared).CopyTo(head[4..]);
        keep[..(4 + compared)].Fill(0xFF);
        Vector128<byte> expected = Vector128.Create(head), bytes = Vector128.Create(keep);
        if (views.Length < length * 16) throw new ArgumentException("Fewer views than rows.", nameof(views));
        ref byte first = ref MemoryMarshal.GetReference(views);
        int words = Masks.Words(length);
        for (int w = 0; w < words; w++)
        {
            int start = w << 6, n = Math.Min(64, length - start);
            ulong word = 0;
            for (int k = 0; k < n; k++)
            {
                Vector128<byte> view = Vector128.LoadUnsafe(ref first, (nuint)((start + k) << 4));
                word |= (Vector128.EqualsAll(view & bytes, expected) ? 1UL : 0) << k;
            }
            word &= valid.IsEmpty ? Masks.LastWord(n) : valid[w];
            if (!inline)
            {
                // A long value whose length and first bytes match: its bytes decide.
                for (ulong candidates = word; candidates != 0; candidates &= candidates - 1)
                {
                    int k = System.Numerics.BitOperations.TrailingZeroCount(candidates);
                    if (!Long(views.Slice((start + k) << 4, 16), buffers).SequenceEqual(literal)) word &= ~(1UL << k);
                }
            }
            mask[w] = word;
        }
    }

    /// <summary>The bytes of a long view (more than 12 bytes) in its data buffer.</summary>
    public static ReadOnlySpan<byte> Long(ReadOnlySpan<byte> view, ReadOnlySpan<ReadOnlyMemory<byte>> buffers)
    {
        int length = BinaryPrimitives.ReadInt32LittleEndian(view);
        int buffer = BinaryPrimitives.ReadInt32LittleEndian(view[8..]), offset = BinaryPrimitives.ReadInt32LittleEndian(view[12..]);
        if ((uint)buffer >= (uint)buffers.Length) throw new InvalidDataException($"A view points into data buffer {buffer} of {buffers.Length}.");
        return buffers[buffer].Span.Slice(offset, length);
    }

    /// <summary>The bytes of a long view (more than 12 bytes) in its data buffer.</summary>
    public static ReadOnlySpan<byte> Long(ReadOnlySpan<byte> view, ReadOnlySpan<BytesBuffer> buffers)
    {
        int length = BinaryPrimitives.ReadInt32LittleEndian(view);
        int buffer = BinaryPrimitives.ReadInt32LittleEndian(view[8..]), offset = BinaryPrimitives.ReadInt32LittleEndian(view[12..]);
        if ((uint)buffer >= (uint)buffers.Length) throw new InvalidDataException($"A view points into data buffer {buffer} of {buffers.Length}.");
        return buffers[buffer].Slice(offset, length);
    }

    /// <summary>FixedSizeBinary: <paramref name="length"/> values of <paramref name="width"/> bytes each.</summary>
    public static void Fixed<TTest>(in TTest test, ReadOnlySpan<byte> values, int width, int length, ReadOnlySpan<ulong> valid, Span<ulong> mask)
        where TTest : struct, IBytesTest
    {
        int words = Masks.Words(length);
        for (int w = 0; w < words; w++)
        {
            int first = w << 6, n = Math.Min(64, length - first);
            ulong slots = valid.IsEmpty ? Masks.LastWord(n) : valid[w], word = 0;
            for (int k = 0; k < n; k++)
            {
                if ((slots >> k & 1) != 0 && test.Test(values.Slice((first + k) * width, width))) word |= 1UL << k;
            }
            mask[w] = word;
        }
    }
}
