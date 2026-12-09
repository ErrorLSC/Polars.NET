using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Text;
using System.Text.Unicode;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// UTF-16 code units into UTF-8, exactly as <see cref="Utf8.FromUtf16"/> transcodes them (status, units read, bytes
/// written, U+FFFD or a stop at an invalid unit), but faster on text outside ASCII: eight code units at a time, each
/// unit's one to three bytes made side by side in 16-bit lanes, widened into a 4-byte word per unit and stored at its
/// place (the place of unit i is i plus the extra bytes of the units before it, counted from the lanes' masks: the
/// stores do not wait on each other). No byte shuffles: <c>Vector128.Shuffle</c> is not accelerated by the .NET 8 JIT,
/// and this runs on any runtime the library does. ASCII runs of eight units are narrowed; long ones go to
/// <see cref="Ascii.FromUtf16"/>'s wide loop (the other byte order: 32 units at a time). Surrogates, the last few units and the last
/// bytes of the destination go to <see cref="Utf8.FromUtf16"/> itself.
/// </summary>
/// <remarks>
/// The fast path may write past <c>written</c>, never past the destination: bytes there are scratch the caller has not
/// been given.
/// </remarks>
internal static unsafe class Utf16Utf8
{
    // Destination room the vector path needs for eight units: 24 bytes, the last unit's word 4 wide from byte 21, and a
    // 16-byte ASCII store.
    private const int Room = 28;

    // An ASCII run this long (code units) goes to Ascii.FromUtf16. Shorter runs stay inline: the handoff costs text where
    // ASCII and other characters take turns (screened against no handoff: mostly ASCII text lost 18 % at 64 units, 12 %
    // at 256; Japanese 4 % either way), and pure ASCII gets the library's speed back (twice the inline loop's).
    private const int LongAsciiRun = 256;

    // Code units given to Utf8.FromUtf16 at a time past a surrogate (more while the last is a high surrogate), doubled up
    // to MaxStretch while the vectors take fewer units between stretches than the last stretch had: text dense with
    // surrogates (emoji every few characters) goes to the library in long calls, each call's start-up cost spread over
    // many units.
    private const int Stretch = 64, MaxStretch = 4096;

    private static readonly bool Vectorized = Vector128.IsHardwareAccelerated && BitConverter.IsLittleEndian;

    /// <summary>
    /// Transcodes <paramref name="source"/>: code units in the machine's byte order, or <paramref name="swapped"/> (each
    /// seen with its bytes reversed: text of the other byte order). Arguments and results as <see cref="Utf8.FromUtf16"/>'s.
    /// </summary>
    public static OperationStatus Transcode(ReadOnlySpan<ushort> source, bool swapped, Span<byte> destination, bool replace, bool final,
        out int read, out int written)
    {
        fixed (ushort* first = source)
        fixed (byte* start = destination)
        {
            ushort* s = first, end = first + source.Length;
            byte* d = start, limit = start + destination.Length;
            int size = Stretch;
            while (true)
            {
                ushort* before = s;
                if (Vectorized) Vectors(ref s, end, ref d, limit, swapped);
                if (s == end)
                {
                    (read, written) = ((int)(s - first), (int)(d - start));
                    return OperationStatus.Done;
                }
                // A surrogate, the last units or the last bytes of the destination: the library, over a stretch that
                // does not end in a high surrogate (a pair is never split) unless the source does.
                size = s - before < size ? Math.Min(2 * size, MaxStretch) : Stretch;
                int stretch = (int)Math.Min(end - s, size);
                while (stretch < end - s && IsHighSurrogate(s[stretch - 1], swapped)) stretch++;
                bool last = stretch == end - s;
                OperationStatus status = Library(new ReadOnlySpan<ushort>(s, stretch), swapped, new Span<byte>(d, (int)(limit - d)), replace,
                    last && final, out int r, out int w);
                s += r;
                d += w;
                if (status != OperationStatus.Done || last)
                {
                    (read, written) = ((int)(s - first), (int)(d - start));
                    return status;
                }
            }
        }
    }

    // Text is encoded in pieces of at least this many code units side by side (fewer pieces than four a thread otherwise).
    // Screened 2^18 to 2^21 (Parse of 8 to 64 MiB, 4 and 16 threads): all alike from 64 MiB; at 8 to 32 MiB Japanese gains
    // most at 2^19 to 2^20, while ASCII (a sixth of the work per unit) lost at 8 MiB on 16 threads below 2^20.
    private const int MinPiece = 1 << 20;

    /// <summary>
    /// Encodes <paramref name="text"/> into UTF-8 in native memory: <paramref name="utf8"/> (pooled, the caller releases
    /// it) holds its <paramref name="length"/> bytes. Long text goes in pieces side by side on up to
    /// <paramref name="maxDegreeOfParallelism"/> threads, about four a thread, never cut inside a surrogate pair: each
    /// piece's bytes are counted, then each piece is encoded at its place. False, with nothing kept, when the text holds
    /// an unpaired surrogate; <paramref name="invalid"/> is then the index of the first one.
    /// </summary>
    public static bool TryToUtf8(ReadOnlySpan<char> text, int maxDegreeOfParallelism, [NotNullWhen(true)] out NativeByteBuffer? utf8, out int length, out int invalid)
    {
        int pieces = maxDegreeOfParallelism > 1 ? (int)Math.Min(4L * maxDegreeOfParallelism, text.Length / MinPiece) : 1;
        ReadOnlySpan<ushort> units = MemoryMarshal.Cast<char, ushort>(text);
        if (pieces <= 1)
        {
            var buffer = new NativeByteBuffer(Math.Max(1, Encoding.UTF8.GetByteCount(text)), pooled: true);
            if (Transcode(units, false, buffer.Span, false, true, out invalid, out length) == OperationStatus.Done)
            {
                (utf8, invalid) = (buffer, -1);
                return true;
            }
            buffer.Release();
            (utf8, length) = (null, 0);
            return false;
        }

        int[] starts = new int[pieces + 1];
        for (int i = 1; i < pieces; i++)
        {
            int at = (int)((long)text.Length * i / pieces);
            starts[i] = char.IsHighSurrogate(text[at - 1]) && char.IsLowSurrogate(text[at]) ? at + 1 : at;
        }
        starts[pieces] = text.Length;
        int threads = Math.Min(maxDegreeOfParallelism, pieces);
        fixed (ushort* first = units)
        {
            nint source = (nint)first;
            // Where each piece's bytes end (its bytes counted, then summed): a lone surrogate counts as U+FFFD's three,
            // more than the strict encoding writes before it stops there.
            long[] ends = new long[pieces + 1];
            WorkGroup.For(0, pieces, threads, i => ends[i + 1] = Encoding.UTF8.GetByteCount(new ReadOnlySpan<char>((char*)source + starts[i],
                starts[i + 1] - starts[i])));
            for (int i = 1; i <= pieces; i++) ends[i] += ends[i - 1];
            if (ends[pieces] > Array.MaxLength)
                throw new ArgumentOutOfRangeException(nameof(text), $"The text takes {ends[pieces]:N0} bytes in UTF-8, more than {Array.MaxLength:N0}: split it.");
            var buffer = new NativeByteBuffer(Math.Max(1, (int)ends[pieces]), pooled: true);
            // The units each piece read before an unpaired surrogate, or -1.
            int[] stops = new int[pieces];
            try
            {
                fixed (byte* bytes = buffer.Span)
                {
                    nint destination = (nint)bytes;
                    WorkGroup.For(0, pieces, threads, i => stops[i] =
                        Transcode(new ReadOnlySpan<ushort>((ushort*)source + starts[i], starts[i + 1] - starts[i]), false,
                            new Span<byte>((byte*)destination + ends[i], (int)(ends[i + 1] - ends[i])), false, true, out int read, out _)
                        == OperationStatus.Done ? -1 : read);
                }
            }
            catch
            {
                buffer.Release();
                throw;
            }
            for (int i = 0; i < pieces; i++)
            {
                if (stops[i] < 0) continue;
                buffer.Release();
                (utf8, length, invalid) = (null, 0, starts[i] + stops[i]);
                return false;
            }
            (utf8, length, invalid) = (buffer, (int)ends[pieces], -1);
            return true;
        }
    }

    // Eight units at a time while they are ASCII or other characters of the basic plane and the destination has room.
    // The positions are kept in locals (registers) and written back once.
    private static void Vectors(ref ushort* source, ushort* end, ref byte* destination, byte* limit, bool swapped)
    {
        ushort* s = source;
        byte* d = destination;
        while (end - s >= 8 && limit - d >= Room)
        {
            Vector128<ushort> v = Load(s, swapped);
            if ((v & Vector128.Create((ushort)0xFF80)) == Vector128<ushort>.Zero)
            {
                Ascii(ref s, end, ref d, limit, swapped, v);
                continue;
            }
            if (Vector128.EqualsAny(v & Vector128.Create((ushort)0xF800), Vector128.Create((ushort)0xD800))) break;
            d = Basic(v, d);
            s += 8;
        }
        source = s;
        destination = d;
    }

    // An ASCII run from s (its first eight units v): narrowed eight at a time, a long one to the library's wide loop.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Ascii(ref ushort* s, ushort* end, ref byte* d, byte* limit, bool swapped, Vector128<ushort> v)
    {
        ushort* from = s;
        while (true)
        {
            Vector128.Narrow(v, v).Store(d);
            s += 8;
            d += 8;
            if (end - s < 8 || limit - d < Room) return;
            v = Load(s, swapped);
            if ((v & Vector128.Create((ushort)0xFF80)) != Vector128<ushort>.Zero) return;
            if (s - from >= LongAsciiRun)
            {
                int done = LongAscii(s, (int)Math.Min(end - s, limit - d), d, swapped);
                s += done;
                d += done;
                return;
            }
        }
    }

    // The rest of a long ASCII run, at most `room` units: returns the units (= bytes) done. The library's wide loop; in
    // the other byte order (the library reads only the machine's) 32 units at a time while they are ASCII, an ASCII unit
    // seen swapped being its byte times 256. Out of line, taking values: the loops above stay small, their positions in
    // registers.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int LongAscii(ushort* s, int room, byte* d, bool swapped)
    {
        if (!swapped)
        {
            System.Text.Ascii.FromUtf16(new ReadOnlySpan<char>(s, room), new Span<byte>(d, room), out int done);
            return done;
        }
        int at = 0;
        for (; room - at >= 32; at += 32)
        {
            Vector128<ushort> a = Vector128.Load(s + at), b = Vector128.Load(s + at + 8), c = Vector128.Load(s + at + 16), e = Vector128.Load(s + at + 24);
            if (((a | b | c | e) & Vector128.Create((ushort)0x80FF)) != Vector128<ushort>.Zero) break;
            Vector128.Narrow(a >> 8, b >> 8).Store(d + at);
            Vector128.Narrow(c >> 8, e >> 8).Store(d + at + 16);
        }
        return at;
    }

    // Eight units of the basic plane, none a surrogate, one to three bytes each: returns the destination after them.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte* Basic(Vector128<ushort> v, byte* d)
    {
        Vector128<ushort> two = Vector128.GreaterThan(v, Vector128.Create((ushort)0x7F));
        Vector128<ushort> three = Vector128.GreaterThan(v, Vector128.Create((ushort)0x7FF));
        // Bits 0-7: unit i takes a second byte; bits 8-15: a third.
        uint extra = Vector128.Narrow(two, three).ExtractMostSignificantBits();
        Vector128<ushort> low = Vector128.Create((ushort)0x80) | (v & Vector128.Create((ushort)0x3F));
        Vector128<ushort> middle = Vector128.Create((ushort)0x80) | ((v >> 6) & Vector128.Create((ushort)0x3F));
        Vector128<ushort> lead = Vector128.ConditionalSelect(three, Vector128.Create((ushort)0xE0) | (v >> 12),
            Vector128.ConditionalSelect(two, Vector128.Create((ushort)0xC0) | (v >> 6), v));
        // Byte 0 the lead, byte 1 the next (a three-byte unit's middle, a two-byte unit's last), byte 2 a three-byte
        // unit's last; bytes past a unit's length are overwritten by the next unit's word.
        Vector128<ushort> pair = lead | (Vector128.ConditionalSelect(three, middle, low) << 8);
        (Vector128<uint> pairs0, Vector128<uint> pairs1) = Vector128.Widen(pair);
        (Vector128<uint> lows0, Vector128<uint> lows1) = Vector128.Widen(low);
        Vector128<uint> words0 = pairs0 | (lows0 << 16), words1 = pairs1 | (lows1 << 16);
        Unsafe.WriteUnaligned(d, words0.GetElement(0));
        Unsafe.WriteUnaligned(d + 1 + BitOperations.PopCount(extra & 0x0101), words0.GetElement(1));
        Unsafe.WriteUnaligned(d + 2 + BitOperations.PopCount(extra & 0x0303), words0.GetElement(2));
        Unsafe.WriteUnaligned(d + 3 + BitOperations.PopCount(extra & 0x0707), words0.GetElement(3));
        Unsafe.WriteUnaligned(d + 4 + BitOperations.PopCount(extra & 0x0F0F), words1.GetElement(0));
        Unsafe.WriteUnaligned(d + 5 + BitOperations.PopCount(extra & 0x1F1F), words1.GetElement(1));
        Unsafe.WriteUnaligned(d + 6 + BitOperations.PopCount(extra & 0x3F3F), words1.GetElement(2));
        Unsafe.WriteUnaligned(d + 7 + BitOperations.PopCount(extra & 0x7F7F), words1.GetElement(3));
        return d + 8 + BitOperations.PopCount(extra);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Vector128<ushort> Load(ushort* s, bool swapped)
    {
        Vector128<ushort> v = Vector128.Load(s);
        return swapped ? (v << 8) | (v >> 8) : v;
    }

    private static bool IsHighSurrogate(ushort unit, bool swapped) => ((swapped ? BinaryPrimitives.ReverseEndianness(unit) : unit) & 0xFC00) == 0xD800;

    // Utf8.FromUtf16 over units in either byte order (swapped ones through a small buffer in the machine's order).
    private static OperationStatus Library(ReadOnlySpan<ushort> source, bool swapped, Span<byte> destination, bool replace, bool final,
        out int read, out int written)
    {
        if (!swapped) return Utf8.FromUtf16(MemoryMarshal.Cast<ushort, char>(source), destination, out read, out written, replace, final);
        Span<ushort> chunk = stackalloc ushort[1024];
        (read, written) = (0, 0);
        while (true)
        {
            int units = Math.Min(chunk.Length, source.Length - read);
            bool last = read + units == source.Length;
            BinaryPrimitives.ReverseEndianness(source.Slice(read, units), chunk[..units]);
            OperationStatus status = Utf8.FromUtf16(MemoryMarshal.Cast<ushort, char>(chunk[..units]), destination[written..], out int r, out int w,
                replace, last && final);
            read += r;
            written += w;
            // A chunk ending in a high surrogate leaves it to the next chunk.
            if (last || status is not (OperationStatus.Done or OperationStatus.NeedMoreData)) return status;
        }
    }
}
