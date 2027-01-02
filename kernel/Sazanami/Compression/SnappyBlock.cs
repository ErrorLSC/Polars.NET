using System.Runtime.CompilerServices;
using System.Runtime.Intrinsics;

namespace Kaminari.Sazanami.Compression;

/// <summary>
/// Decompression of the raw Snappy format (format_description.txt): the uncompressed length as a varint, then
/// literals and copies (back references of 1-, 2- or 4-byte offsets). Writes straight into the destination: no
/// scratch, no extra copy. While both buffers have a margin left, literals and copies move whole vectors and words
/// without room checks (the margin holds what they move past their own bytes); the last bytes are decoded with every
/// read and write checked against the buffers. Offsets are checked everywhere. Shared by the formats that store Snappy
/// blocks (Parquet pages, ORC chunks, Avro blocks).
/// <para>
/// The fast loop is built around the one chain every tag hangs on: where the next tag is. It keeps the 8 bytes after
/// the tag in a register (a short literal's bytes, a copy's offset, and the next tag itself, shifted out without a
/// load), takes a copy's length and offset from a table (no branch on the kind of copy) and runs a short literal
/// straight into the copy that follows it. Longer runs of bytes that repeat with a period under 16 (and any of a
/// period under 8) are made in registers, not read back from what was just written; a copy of up to 16 bytes from
/// 8 to 15 back is two words, the second reading what the first wrote.
/// </para>
/// </summary>
internal static unsafe class SnappyBlock
{
    // A step of the fast loop (a short literal and the copy after it, or a literal of up to 60 bytes) reads at most 65
    // bytes past its first tag and writes at most 71 past op.
    private const int FastMargin = 80;

    // What the fast loop looks up, as constant data (no static constructor, no allocation).
    // [tag], for a copy's tag: the mask of its offset in the 4 bytes after the tag | its length << 32.
    // [256 + tag]: the offset's high part (in the tag of a copy with a 1-byte offset); less 0x800000 for a copy the
    //   fast path does not take (over 16 bytes, or of a 4-byte offset, whose mask is 0), which makes its offset negative.
    // [512 + offset], for an offset of 1-7: the factor that repeats that many low bytes through a word.
    // [520 + offset]: the bits a word of the repeated bytes is turned by to give the next word | the bits by which
    //   the period used (a multiple of the offset, 8 to 14 bytes) is over 8 bytes << 8.
    private static ReadOnlySpan<ulong> Table =>
    [
        0x0, 0x4000000FF, 0x10000FFFF, 0x100000000, 0x0, 0x5000000FF, 0x20000FFFF, 0x200000000,
        0x0, 0x6000000FF, 0x30000FFFF, 0x300000000, 0x0, 0x7000000FF, 0x40000FFFF, 0x400000000,
        0x0, 0x8000000FF, 0x50000FFFF, 0x500000000, 0x0, 0x9000000FF, 0x60000FFFF, 0x600000000,
        0x0, 0xA000000FF, 0x70000FFFF, 0x700000000, 0x0, 0xB000000FF, 0x80000FFFF, 0x800000000,
        0x0, 0x4000000FF, 0x90000FFFF, 0x900000000, 0x0, 0x5000000FF, 0xA0000FFFF, 0xA00000000,
        0x0, 0x6000000FF, 0xB0000FFFF, 0xB00000000, 0x0, 0x7000000FF, 0xC0000FFFF, 0xC00000000,
        0x0, 0x8000000FF, 0xD0000FFFF, 0xD00000000, 0x0, 0x9000000FF, 0xE0000FFFF, 0xE00000000,
        0x0, 0xA000000FF, 0xF0000FFFF, 0xF00000000, 0x0, 0xB000000FF, 0x100000FFFF, 0x1000000000,
        0x0, 0x4000000FF, 0x110000FFFF, 0x1100000000, 0x0, 0x5000000FF, 0x120000FFFF, 0x1200000000,
        0x0, 0x6000000FF, 0x130000FFFF, 0x1300000000, 0x0, 0x7000000FF, 0x140000FFFF, 0x1400000000,
        0x0, 0x8000000FF, 0x150000FFFF, 0x1500000000, 0x0, 0x9000000FF, 0x160000FFFF, 0x1600000000,
        0x0, 0xA000000FF, 0x170000FFFF, 0x1700000000, 0x0, 0xB000000FF, 0x180000FFFF, 0x1800000000,
        0x0, 0x4000000FF, 0x190000FFFF, 0x1900000000, 0x0, 0x5000000FF, 0x1A0000FFFF, 0x1A00000000,
        0x0, 0x6000000FF, 0x1B0000FFFF, 0x1B00000000, 0x0, 0x7000000FF, 0x1C0000FFFF, 0x1C00000000,
        0x0, 0x8000000FF, 0x1D0000FFFF, 0x1D00000000, 0x0, 0x9000000FF, 0x1E0000FFFF, 0x1E00000000,
        0x0, 0xA000000FF, 0x1F0000FFFF, 0x1F00000000, 0x0, 0xB000000FF, 0x200000FFFF, 0x2000000000,
        0x0, 0x4000000FF, 0x210000FFFF, 0x2100000000, 0x0, 0x5000000FF, 0x220000FFFF, 0x2200000000,
        0x0, 0x6000000FF, 0x230000FFFF, 0x2300000000, 0x0, 0x7000000FF, 0x240000FFFF, 0x2400000000,
        0x0, 0x8000000FF, 0x250000FFFF, 0x2500000000, 0x0, 0x9000000FF, 0x260000FFFF, 0x2600000000,
        0x0, 0xA000000FF, 0x270000FFFF, 0x2700000000, 0x0, 0xB000000FF, 0x280000FFFF, 0x2800000000,
        0x0, 0x4000000FF, 0x290000FFFF, 0x2900000000, 0x0, 0x5000000FF, 0x2A0000FFFF, 0x2A00000000,
        0x0, 0x6000000FF, 0x2B0000FFFF, 0x2B00000000, 0x0, 0x7000000FF, 0x2C0000FFFF, 0x2C00000000,
        0x0, 0x8000000FF, 0x2D0000FFFF, 0x2D00000000, 0x0, 0x9000000FF, 0x2E0000FFFF, 0x2E00000000,
        0x0, 0xA000000FF, 0x2F0000FFFF, 0x2F00000000, 0x0, 0xB000000FF, 0x300000FFFF, 0x3000000000,
        0x0, 0x4000000FF, 0x310000FFFF, 0x3100000000, 0x0, 0x5000000FF, 0x320000FFFF, 0x3200000000,
        0x0, 0x6000000FF, 0x330000FFFF, 0x3300000000, 0x0, 0x7000000FF, 0x340000FFFF, 0x3400000000,
        0x0, 0x8000000FF, 0x350000FFFF, 0x3500000000, 0x0, 0x9000000FF, 0x360000FFFF, 0x3600000000,
        0x0, 0xA000000FF, 0x370000FFFF, 0x3700000000, 0x0, 0xB000000FF, 0x380000FFFF, 0x3800000000,
        0x0, 0x4000000FF, 0x390000FFFF, 0x3900000000, 0x0, 0x5000000FF, 0x3A0000FFFF, 0x3A00000000,
        0x0, 0x6000000FF, 0x3B0000FFFF, 0x3B00000000, 0x0, 0x7000000FF, 0x3C0000FFFF, 0x3C00000000,
        0x0, 0x8000000FF, 0x3D0000FFFF, 0x3D00000000, 0x0, 0x9000000FF, 0x3E0000FFFF, 0x3E00000000,
        0x0, 0xA000000FF, 0x3F0000FFFF, 0x3F00000000, 0x0, 0xB000000FF, 0x400000FFFF, 0x4000000000,
        0x0, 0x0, 0x0, 0xFFFFFFFFFF800000, 0x0, 0x0, 0x0, 0xFFFFFFFFFF800000,
        0x0, 0x0, 0x0, 0xFFFFFFFFFF800000, 0x0, 0x0, 0x0, 0xFFFFFFFFFF800000,
        0x0, 0x0, 0x0, 0xFFFFFFFFFF800000, 0x0, 0x0, 0x0, 0xFFFFFFFFFF800000,
        0x0, 0x0, 0x0, 0xFFFFFFFFFF800000, 0x0, 0x0, 0x0, 0xFFFFFFFFFF800000,
        0x0, 0x100, 0x0, 0xFFFFFFFFFF800000, 0x0, 0x100, 0x0, 0xFFFFFFFFFF800000,
        0x0, 0x100, 0x0, 0xFFFFFFFFFF800000, 0x0, 0x100, 0x0, 0xFFFFFFFFFF800000,
        0x0, 0x100, 0x0, 0xFFFFFFFFFF800000, 0x0, 0x100, 0x0, 0xFFFFFFFFFF800000,
        0x0, 0x100, 0x0, 0xFFFFFFFFFF800000, 0x0, 0x100, 0x0, 0xFFFFFFFFFF800000,
        0x0, 0x200, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x200, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x200, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x200, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x200, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x200, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x200, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x200, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x300, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x300, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x300, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x300, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x300, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x300, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x300, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x300, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x400, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x400, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x400, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x400, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x400, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x400, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x400, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x400, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x500, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x500, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x500, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x500, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x500, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x500, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x500, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x500, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x600, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x600, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x600, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x600, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x600, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x600, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x600, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x600, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x700, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x700, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x700, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x700, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x700, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x700, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x700, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000, 0x0, 0x700, 0xFFFFFFFFFF800000, 0xFFFFFFFFFF800000,
        0x0, 0x101010101010101, 0x1000100010001, 0x1000001000001, 0x100000001, 0x10000000001, 0x1000000000001, 0x100000000000001,
        0x0, 0x0, 0x0, 0x810, 0x0, 0x1018, 0x2010, 0x3008,
    ];

    /// <summary>The uncompressed length the data declares (its leading varint).</summary>
    /// <exception cref="InvalidDataException">The varint is damaged.</exception>
    public static int UncompressedLength(ReadOnlySpan<byte> source)
    {
        uint length = 0;
        for (int i = 0, shift = 0; ; i++, shift += 7)
        {
            if (i >= source.Length || shift > 28) throw Damaged();
            byte b = source[i];
            length |= (uint)(b & 0x7F) << shift;
            if (b < 0x80) break;
        }
        if (length > int.MaxValue) throw Damaged();
        return (int)length;
    }

    /// <summary>Decompresses <paramref name="source"/> into <paramref name="destination"/>; returns the bytes written.</summary>
    /// <exception cref="InvalidDataException">The data is damaged, or its length is not the destination's.</exception>
    public static int Decompress(ReadOnlySpan<byte> source, Span<byte> destination) => Decode(source, destination, destination.Length);

    /// <summary>
    /// Decompresses the start of <paramref name="source"/> (whose whole length is <paramref name="destination"/>'s):
    /// at least its first <paramref name="minimum"/> bytes, perhaps a few more (the rest of the literal or copy that
    /// reaches them); returns the bytes written, the leading bytes of what <see cref="Decompress"/> writes. Only the
    /// part decoded is checked.
    /// </summary>
    /// <exception cref="InvalidDataException">The part decoded is damaged, or the data's length is not the destination's.</exception>
    public static int DecompressPrefix(ReadOnlySpan<byte> source, Span<byte> destination, int minimum)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(minimum);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(minimum, destination.Length);
        return Decode(source, destination, minimum);
    }

    /// <summary>
    /// Decodes elements that are a whole by themselves, without a length before them, into exactly <paramref name="destination"/>; false where they are not (a copy from before the
    /// first of them, more or fewer bytes), the destination then partly written.
    /// </summary>
    public static bool TryDecodeElements(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        try
        {
            return Decode(source, destination, destination.Length, hasLength: false) == destination.Length;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }

    /// <summary>Decodes until at least <paramref name="stop"/> bytes are written (the whole data when it is the destination's length).</summary>
    private static int Decode(ReadOnlySpan<byte> source, Span<byte> destination, int stop, bool hasLength = true)
    {
        fixed (byte* src = source)
        fixed (byte* dst = destination)
        fixed (ulong* table = Table)
        {
            byte* ip = src, iend = src + source.Length;
            ulong length = hasLength ? 0 : (ulong)destination.Length;
            for (int shift = 0; hasLength; shift += 7)
            {
                if (ip >= iend || shift > 28) throw Damaged();
                byte b = *ip++;
                length |= (ulong)(b & 0x7F) << shift;
                if (b < 0x80) break;
            }
            if (length != (ulong)destination.Length) throw new InvalidDataException($"The Snappy data holds {length} bytes; {destination.Length} were expected.");

            byte* op = dst, oend = dst + destination.Length, ostop = dst + stop;
            nint fast = Math.Min(stop, destination.Length - FastMargin); // the fast loop writes up to here
            while (ip < iend && op < ostop)
            {
                // The fast loop where it may run: 8 bytes written, and its margin left in both buffers. It returns at
                // the end of that, and before a literal over 60 bytes or a copy of a bad offset: one tag is then
                // decoded here, with every read and write checked.
                if (op - dst >= 8 && iend - ip > FastMargin && op - dst < fast)
                {
                    DecodeFast(dst, ref ip, iend - FastMargin, ref op, dst + fast, table);
                    if (op >= ostop) break;
                }
                uint tag = *ip++;
                switch (tag & 3)
                {
                    case 0:
                    {
                        nuint n = (tag >> 2) + 1;
                        if (n > 60)
                        {
                            int bytes = (int)n - 60;
                            if (iend - ip < bytes) throw Damaged();
                            nuint value = 0;
                            for (int k = 0; k < bytes; k++) value |= (nuint)ip[k] << (8 * k);
                            ip += bytes;
                            n = value + 1;
                        }
                        if ((nuint)(iend - ip) < n || (nuint)(oend - op) < n) throw Damaged();
                        if (n <= 16 && iend - ip >= 16 && oend - op >= 16)
                            Vector128.Store(Vector128.Load(ip), op);
                        else
                            Buffer.MemoryCopy(ip, op, (long)n, (long)n);
                        ip += n;
                        op += n;
                        break;
                    }
                    case 1:
                    {
                        if (ip >= iend) throw Damaged();
                        int n = (int)((tag >> 2) & 7) + 4;
                        int offset = (int)((tag >> 5) << 8) | *ip++;
                        op = Copy(dst, op, oend, offset, n);
                        break;
                    }
                    case 2:
                    {
                        if (iend - ip < 2) throw Damaged();
                        int n = (int)(tag >> 2) + 1;
                        int offset = Unsafe.ReadUnaligned<ushort>(ip);
                        ip += 2;
                        op = Copy(dst, op, oend, offset, n);
                        break;
                    }
                    default:
                    {
                        if (iend - ip < 4) throw Damaged();
                        int n = (int)(tag >> 2) + 1;
                        uint offset = Unsafe.ReadUnaligned<uint>(ip);
                        ip += 4;
                        if (offset > int.MaxValue) throw Damaged();
                        op = Copy(dst, op, oend, (int)offset, n);
                        break;
                    }
                }
            }
            if (op < ostop) throw new InvalidDataException($"The Snappy data ends after {op - dst} of its {destination.Length} bytes.");
            if (op == oend && ip < iend) throw Damaged(); // more after the declared length
            return (int)(op - dst);
        }
    }

    /// <summary>
    /// Decodes while the input is before <paramref name="ifast"/> and the output before
    /// <paramref name="ofastPointer"/> (both leave <see cref="FastMargin"/> bytes), from at least 8 bytes written on,
    /// without room checks. Stops before a literal over 60 bytes and before a copy whose offset is 0 or reaches before
    /// the start: the caller decodes that tag. Not inlined: among the caller's pinned spans and calls its loop
    /// would lose its registers.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void DecodeFast(byte* dst, ref byte* ipRef, byte* ifast, ref byte* opRef, byte* ofastPointer, ulong* table)
    {
        byte* ip = ipRef, start = dst + 8;
        nuint o = (nuint)(opRef - start), ofast = (nuint)(ofastPointer - start);
        ulong t = *ip;
        do
        {
            ulong w = Unsafe.ReadUnaligned<ulong>(ip + 1); // the 8 bytes after the tag: a short literal, a copy's offset, the next tag
            if ((t & 3) == 0)
            {
                if ((byte)t >= 28)
                {
                    if ((byte)t >= 240) break; // a literal over 60 bytes: the caller's
                    nuint length = ((nuint)(byte)t >> 2) + 1;
                    byte* to = start + o;
                    Vector128.Store(Vector128.Load(ip + 1), to);
                    if (length > 16)
                    {
                        Vector128.Store(Vector128.Load(ip + 17), to + 16);
                        Vector128.Store(Vector128.Load(ip + 33), to + 32);
                        Vector128.Store(Vector128.Load(ip + 49), to + 48);
                    }
                    o += length;
                    ip += length + 1;
                    t = *ip;
                    continue;
                }
                // A literal of up to 7 bytes: the next tag is in the word, and is a copy's nearly always.
                Unsafe.WriteUnaligned(start + o, w);
                nuint bytes = (nuint)((t + 8) >> 2) & 15; // the tag and its bytes
                o += bytes - 1;
                ip += bytes;
                t = w >> (int)(t * 2 + 8);
                if ((t & 3) == 0) continue;
                w = Unsafe.ReadUnaligned<ulong>(ip + 1);
            }

            // A copy. (A literal's tag would find 0 in the table, an offset the caller refuses.)
            nuint tag = (byte)t;
            nuint offset = (nuint)((long)((uint)w & *(uint*)(table + tag)) + (long)table[256 + tag]);
            nuint n = ((byte*)(table + tag))[4];
            nuint i = o - offset;
            if (i + 8 > o)
            {
                // Not up to 16 bytes from 8 or more back: a long copy, one of a 4-byte offset, one that repeats a
                // few bytes, or a bad offset.
                nuint kind = tag & 3;
                if (kind == 3) offset = (uint)w; else if ((long)offset < 0) offset += 0x800000;
                if (offset - 1 >= o + 8) break; // 0, or before the start: the caller refuses it
                byte* op = start + o, from = op - offset;
                if (offset >= 16)
                {
                    // All four blocks, each reading bytes written before it.
                    Vector128.Store(Vector128.Load(from), op);
                    Vector128.Store(Vector128.Load(from + 16), op + 16);
                    Vector128.Store(Vector128.Load(from + 32), op + 32);
                    Vector128.Store(Vector128.Load(from + 48), op + 48);
                }
                else
                {
                    // The bytes repeat with a period under 16: the words of the repetition are made in registers,
                    // each from the two before it (turned by what the period is over 8 bytes), none read back from
                    // what was just written.
                    ulong a, b;
                    int turn;
                    if (offset >= 8)
                    {
                        a = Unsafe.ReadUnaligned<ulong>(from);
                        turn = (int)(offset - 8) * 8;
                        b = (Unsafe.ReadUnaligned<ulong>(from + 8) & ((1ul << turn) - 1)) | a << turn;
                    }
                    else
                    {
                        // From the last 8 bytes written, not the 8 at the copy's start: those reach into what is
                        // not written yet, and a load over several stores waits for them all.
                        a = (Unsafe.ReadUnaligned<ulong>(op - 8) >> (int)(64 - 8 * offset)) * table[512 + offset];
                        ulong turns = table[520 + offset];
                        b = a >> (int)(byte)turns;
                        b |= b << 1 << (63 - (byte)turns);
                        turn = (int)(turns >> 8);
                    }
                    if (turn == 0)
                    {
                        Vector128<ulong> word = Vector128.Create(a);
                        Vector128.Store(word, (ulong*)op);
                        if (n > 16)
                        {
                            Vector128.Store(word, (ulong*)(op + 16));
                            Vector128.Store(word, (ulong*)(op + 32));
                            Vector128.Store(word, (ulong*)(op + 48));
                        }
                    }
                    else
                    {
                        Unsafe.WriteUnaligned(op, a);
                        Unsafe.WriteUnaligned(op + 8, b);
                        for (nuint k = 16; k < n; k += 8)
                        {
                            ulong c = a >> 1 >> (63 - turn) | b << turn;
                            Unsafe.WriteUnaligned(op + k, c);
                            a = b;
                            b = c;
                        }
                    }
                }
                o += n;
                ip += kind + 1 + (kind >> 1 & kind);
                t = *ip;
                continue;
            }

            // Up to 16 bytes from 8 or more back: two words, the second reading what the first wrote when the
            // offset is under 16. Last in the loop: it is the path taken most, and falls into the loop's test.
            Unsafe.WriteUnaligned(start + o, Unsafe.ReadUnaligned<ulong>(start + i));
            Unsafe.WriteUnaligned(start + o + 8, Unsafe.ReadUnaligned<ulong>(start + i + 8));
            o += n;
            nuint step = (nuint)(t + 1) & 3; // the tag and its 1 or 2 bytes
            t = w >> ((int)t * 8 & 0x18);
            ip += step;
        }
        while (ip < ifast && o < ofast);
        ipRef = ip;
        opRef = start + o;
    }

    /// <summary>Copies <paramref name="n"/> bytes from <paramref name="offset"/> back (they may overlap the bytes being written).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte* Copy(byte* start, byte* op, byte* oend, int offset, int n)
    {
        if (offset <= 0 || offset > op - start || n > oend - op) throw Damaged();
        byte* from = op - offset;
        if (offset >= 16 && oend - op >= 64)
        {
            // n ≤ 64: up to four 16-byte blocks, each reading bytes written before it (offset ≥ 16).
            Vector128.Store(Vector128.Load(from), op);
            if (n > 16)
            {
                Vector128.Store(Vector128.Load(from + 16), op + 16);
                if (n > 32)
                {
                    Vector128.Store(Vector128.Load(from + 32), op + 32);
                    if (n > 48) Vector128.Store(Vector128.Load(from + 48), op + 48);
                }
            }
        }
        else if (offset >= 8 && oend - op >= n + 8)
        {
            // Eight bytes at a time: a later word may read what an earlier one wrote, which is the repetition wanted
            // (offset ≥ 8 keeps each word's source written before it is read); the last word may write past n (room checked).
            for (int k = 0; k < n; k += 8) Unsafe.WriteUnaligned(op + k, Unsafe.ReadUnaligned<ulong>(from + k));
        }
        else
        {
            for (int k = 0; k < n; k++) op[k] = from[k];
        }
        return op + n;
    }

    private static InvalidDataException Damaged() => new("The Snappy data is damaged.");
}
