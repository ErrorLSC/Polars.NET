using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// ORC's run-length encodings, each decoding a stream's leading values in one call (the rest of the stream is left
/// unread): byte runs, booleans (bits most significant first, as byte runs), and integers in version 1 (runs with a
/// delta, varint literals) and version 2 (short repeats, direct bit-packed runs, patched bases, deltas). Damaged input
/// throws <see cref="InvalidDataException"/>, which the column reading it names.
/// </summary>
internal static class OrcRle
{
    /// <summary>The bit widths a 5-bit width code of version 2 stands for.</summary>
    internal static ReadOnlySpan<byte> Widths => [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 26, 28, 30, 32, 40, 48, 56, 64];

    /// <summary>
    /// Decodes <paramref name="values"/>.Length bytes of a byte run-length stream, after the first
    /// <paramref name="skip"/> (those of a row group's run before its first value).
    /// </summary>
    public static void Bytes(ReadOnlySpan<byte> stream, Span<byte> values, long skip = 0)
    {
        int pos = 0, n = 0;
        while (n < values.Length)
        {
            if (pos >= stream.Length) throw Ended(n, values.Length);
            int control = (sbyte)stream[pos++];
            if (control >= 0)
            {
                // A run of control + 3 copies of the next byte.
                if (pos >= stream.Length) throw Ended(n, values.Length);
                int length = control + 3;
                if (skip >= length)
                {
                    skip -= length;
                    pos++;
                    continue;
                }
                int run = Math.Min(length - (int)skip, values.Length - n);
                skip = 0;
                values.Slice(n, run).Fill(stream[pos++]);
                n += run;
            }
            else
            {
                int literals = -control;
                if (stream.Length - pos < Math.Min(literals, skip + values.Length - n)) throw Ended(n, values.Length);
                if (skip >= literals)
                {
                    skip -= literals;
                    pos += literals;
                    continue;
                }
                int take = Math.Min(literals - (int)skip, values.Length - n);
                stream.Slice(pos + (int)skip, take).CopyTo(values[n..]);
                pos += literals;
                n += take;
                skip = 0;
            }
        }
    }

    /// <summary>
    /// Decodes <paramref name="values"/>.Length booleans (bits most significant first, stored as byte runs) as one byte each,
    /// 1 for true and 0 for false, into <paramref name="values"/>; <paramref name="scratch"/> holds the packed bytes (one
    /// more than the values take). From a row group's position: after <paramref name="skipBytes"/> bytes and
    /// <paramref name="skipBits"/> bits of the next.
    /// </summary>
    public static void Booleans(ReadOnlySpan<byte> stream, Span<byte> values, Span<byte> scratch, long skipBytes = 0, int skipBits = 0)
    {
        int bytes = (skipBits + values.Length + 7) >> 3;
        Span<byte> packed = scratch[..bytes];
        Bytes(stream, packed, skipBytes);
        if (skipBits > 0)
        {
            // The bits moved up to the first byte's top (a row group starts within a byte once a run).
            for (int i = 0; i < bytes - 1; i++) packed[i] = (byte)(packed[i] << skipBits | packed[i + 1] >> (8 - skipBits));
            packed[bytes - 1] <<= skipBits;
        }
        int whole = values.Length >> 3;
        for (int i = 0; i < whole; i++) Unsafe.WriteUnaligned(ref values[i << 3], SpreadMsbFirst[packed[i]]);
        for (int i = whole << 3; i < values.Length; i++) values[i] = (byte)((packed[i >> 3] >> (7 - (i & 7))) & 1);
    }

    /// <summary>Decodes <paramref name="values"/>.Length integers of a version 1 stream (zigzag varints where <paramref name="signed"/>).</summary>
    public static void IntegersV1(ReadOnlySpan<byte> stream, Span<long> values, bool signed) => new IntegerRuns(stream, v2: false, signed, default).Read(values);

    /// <summary>Decodes <paramref name="values"/>.Length integers of a version 2 stream (zigzag-encoded where <paramref name="signed"/>).</summary>
    public static void IntegersV2(ReadOnlySpan<byte> stream, Span<long> values, bool signed) =>
        new IntegerRuns(stream, v2: true, signed, stackalloc long[IntegerRuns.MaxRun]).Read(values);

    /// <summary>Direct: the values bit-packed at a width; returns the position after them.</summary>
    internal static int Direct(ReadOnlySpan<byte> stream, int pos, int width, Span<long> target, bool signed)
    {
        int bytes = (int)BitUnpackingMsb.PackedBytes(target.Length, width);
        if (stream.Length - pos < bytes) throw new InvalidDataException("A direct run of the integer stream runs past its end.");
        // The values' bytes, and (as far as the stream goes) the 8 after them that the unpacking kernels may read.
        ReadOnlySpan<byte> packed = stream.Slice(pos, Math.Min(bytes + 8, stream.Length - pos));
        if (signed) BitUnpackingMsb.UnpackZigZag(packed, 0, width, target);
        else BitUnpackingMsb.Unpack(packed, 0, width, target);
        return pos + bytes;
    }

    /// <summary>
    /// Patched base: values above a sign-magnitude base, bit-packed at a width most fit, the few wider ones patched with
    /// their high bits from a list of (gap, patch) entries; returns the position after the run.
    /// </summary>
    internal static int PatchedBase(ReadOnlySpan<byte> stream, int pos, int width, Span<long> target)
    {
        if (stream.Length - pos < 4) throw new InvalidDataException("A patched-base header of the integer stream runs past its end.");
        int baseBytes = ((stream[pos + 2] >> 5) & 7) + 1;
        int patchWidth = Widths[stream[pos + 2] & 31];
        int gapWidth = ((stream[pos + 3] >> 5) & 7) + 1;
        int patches = stream[pos + 3] & 31;
        pos += 4;
        if (stream.Length - pos < baseBytes) throw new InvalidDataException("A patched-base run of the integer stream runs past its end.");
        ulong raw = 0;
        for (int i = 0; i < baseBytes; i++) raw = raw << 8 | stream[pos + i];
        pos += baseBytes;
        // The base's top bit is its sign.
        ulong signBit = 1UL << (baseBytes * 8 - 1);
        long @base = (raw & signBit) != 0 ? -(long)(raw & ~signBit) : (long)raw;
        pos = Direct(stream, pos, width, target, signed: false);
        // A patch's width is rounded up to the width codes, so with the values' it may pass 64 bits (ORC Java writes
        // 56-bit patches above 10-bit values): its top bits are zero, shifted out as ORC's readers shift them. Above
        // 64-bit values nothing can be patched.
        if (width >= 64 && patches > 0) throw new InvalidDataException($"A patched-base run patches {patchWidth} bits above {width}-bit values.");
        int entryWidth = ClosestFixedBits(gapWidth + patchWidth);
        if (entryWidth > 64) throw new InvalidDataException("A patched-base run's patch entries are wider than 64 bits.");
        int entryBytes = (int)BitUnpackingMsb.PackedBytes(patches, entryWidth);
        if (stream.Length - pos < entryBytes) throw new InvalidDataException("A patched-base patch list runs past the end of the integer stream.");
        Span<ulong> entries = stackalloc ulong[32];
        entries = entries[..patches];
        BitUnpackingMsb.Unpack(stream.Slice(pos, entryBytes), 0, entryWidth, entries);
        pos += entryBytes;
        ulong patchMask = patchWidth == 64 ? ulong.MaxValue : (1UL << patchWidth) - 1;
        long index = 0;
        for (int p = 0; p < patches; p++)
        {
            ulong gap = entries[p] >> patchWidth, patch = entries[p] & patchMask;
            index += (long)gap;
            // A gap of 255 with no patch only moves on.
            if (gap == 255 && patch == 0) continue;
            if (index >= target.Length) throw new InvalidDataException("A patched-base patch lies past the end of its run.");
            target[(int)index] = (long)((ulong)target[(int)index] | patch << width);
        }
        foreach (ref long v in target) v = @base + v;
        return pos;
    }

    /// <summary>Delta: a base, a first delta, then the other deltas' magnitudes bit-packed (or all equal); returns the position after the run.</summary>
    internal static int Delta(ReadOnlySpan<byte> stream, int pos, int widthCode, Span<long> target, bool signed)
    {
        long value = ReadVarint(stream, ref pos, signed);
        long delta = ReadVarint(stream, ref pos, signed: true);
        target[0] = value;
        if (target.Length == 1) return pos;
        target[1] = value = unchecked(value + delta);
        if (widthCode == 0)
        {
            for (int i = 2; i < target.Length; i++) target[i] = value = unchecked(value + delta);
            return pos;
        }
        int width = Widths[widthCode];
        Span<long> rest = target[2..];
        int bytes = (int)BitUnpackingMsb.PackedBytes(rest.Length, width);
        if (stream.Length - pos < bytes) throw new InvalidDataException("A delta run of the integer stream runs past its end.");
        BitUnpackingMsb.Unpack(stream.Slice(pos, Math.Min(bytes + 8, stream.Length - pos)), 0, width, rest);
        // The first delta's sign is every delta's sign.
        if (delta < 0)
        {
            foreach (ref long v in rest) v = value = unchecked(value - v);
        }
        else
        {
            foreach (ref long v in rest) v = value = unchecked(value + v);
        }
        return pos + bytes;
    }

    /// <summary>
    /// The width of the 5-bit width codes (<see cref="Widths"/>) that holds <paramref name="bits"/> bits (0 counts as 1);
    /// past 64, <paramref name="bits"/> itself (no code holds them: only a damaged patch's gap and patch widths add up so).
    /// </summary>
    internal static int ClosestFixedBits(int bits) => (uint)bits < (uint)FixedBits.Length ? FixedBits[bits] : bits;

    // By bit count 0–64: the width of the codes that holds it.
    private static ReadOnlySpan<byte> FixedBits =>
    [
        1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 26, 26, 28, 28, 30, 30, 32, 32,
        40, 40, 40, 40, 40, 40, 40, 40, 48, 48, 48, 48, 48, 48, 48, 48, 56, 56, 56, 56, 56, 56, 56, 56, 64, 64, 64, 64, 64, 64, 64, 64,
    ];

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static long ReadVarint(ReadOnlySpan<byte> stream, ref int pos, bool signed)
    {
        (ulong raw, int end) = Varint.Read(stream, pos);
        if (end < 0) throw new InvalidDataException("A varint of the integer stream is damaged or runs past its end.");
        pos = end;
        return signed ? Varint.ZigZag(raw) : (long)raw;
    }

    internal static InvalidDataException Ended(long read, long wanted) => new($"The stream ends after {read} of its {wanted} values.");

    /// <summary>Per byte, its bits most significant first spread over 8 bytes of 0 or 1 (little-endian words).</summary>
    private static readonly ulong[] SpreadMsbFirst = [.. Enumerable.Range(0, 256).Select(static b =>
    {
        ulong word = 0;
        for (int i = 0; i < 8; i++) word |= (ulong)((b >> (7 - i)) & 1) << (i * 8);
        return word;
    })];
}

/// <summary>
/// An integer stream of version 1 or 2 read a block of values at a time, each call going on where the last stopped. A
/// version 2 run that goes past the values asked for is decoded whole into the run buffer, its rest handed out first by
/// the next call; a version 1 run is followed value by value (its literals read only as far as they are asked for).
/// Read through a window (<see cref="OrcStreamWindow"/>), a run starts with all of its bytes at hand.
/// </summary>
internal ref struct IntegerRuns
{
    /// <summary>The most values a version 2 run holds: the size of the run buffer it needs.</summary>
    public const int MaxRun = 512;

    /// <summary>
    /// More bytes than any run takes (version 2: 512 values of 64 bits and the patches of a patched base, about 4.4 KB;
    /// version 1: 128 varints): a run starts with as many at hand, or the stream's end.
    /// </summary>
    private const int RunBytes = 8192;

    private readonly OrcStreamWindow? _window;
    private ReadOnlySpan<byte> _stream; // the bytes at hand (through a window: from its position on)
    private readonly Span<long> _run;
    private readonly bool _v2, _signed;
    private int _pos;
    private int _runAt, _runEnd; // version 2: the values of the run buffer not handed out yet
    private int _left;           // version 1: the values left of the run under way
    private bool _literals;      // version 1: whether that run is literals (else a base and a delta)
    private long _value, _delta; // version 1: the next value of a run of deltas, and its delta
    private long _read;          // the values handed out before (for messages)

    /// <summary>
    /// The integers of <paramref name="stream"/>, of version 2 (else 1), zigzag-encoded where <paramref name="signed"/>;
    /// <paramref name="run"/> is the run buffer, of <see cref="MaxRun"/> values (version 2; version 1 needs none).
    /// </summary>
    public IntegerRuns(ReadOnlySpan<byte> stream, bool v2, bool signed, Span<long> run)
    {
        if (v2 && run.Length < MaxRun) throw new ArgumentException($"A version 2 stream needs a run buffer of {MaxRun} values.", nameof(run));
        _stream = stream;
        _run = run;
        _v2 = v2;
        _signed = signed;
    }

    /// <summary>The integers of the stream <paramref name="window"/> reads, as the other constructor takes them.</summary>
    public IntegerRuns(OrcStreamWindow window, bool v2, bool signed, Span<long> run) : this(window.Ahead(RunBytes), v2, signed, run) => _window = window;

    /// <summary>The bytes at hand once fewer than a run may take are: the window's from the position on (the position then 0).</summary>
    private readonly ReadOnlySpan<byte> AtHand(ReadOnlySpan<byte> stream, scoped ref int pos)
    {
        if (stream.Length - pos >= RunBytes || _window is null) return stream;
        _window.Advance(pos);
        pos = 0;
        return _window.Ahead(RunBytes);
    }

    /// <summary>Passes over the next <paramref name="count"/> values (those of a row group's run before its first).</summary>
    /// <exception cref="InvalidDataException">The stream is damaged, or ends before them.</exception>
    public void Skip(long count)
    {
        Span<long> passed = stackalloc long[128];
        while (count > 0)
        {
            int n = (int)Math.Min(count, passed.Length);
            Read(passed[..n]);
            count -= n;
        }
    }

    /// <summary>Decodes the next <paramref name="values"/>.Length values.</summary>
    /// <exception cref="InvalidDataException">The stream is damaged, or ends before them.</exception>
    public void Read(scoped Span<long> values)
    {
        if (values.IsEmpty) return;
        if (_v2) ReadV2(values);
        else ReadV1(values);
        _read += values.Length;
    }

    private void ReadV1(scoped Span<long> values)
    {
        ReadOnlySpan<byte> stream = _stream;
        int pos = _pos, n = 0;
        while (n < values.Length)
        {
            if (_left == 0)
            {
                stream = AtHand(stream, ref pos);
                if (pos >= stream.Length) throw OrcRle.Ended(_read + n, _read + values.Length);
                int control = (sbyte)stream[pos++];
                if (control >= 0)
                {
                    // A run of control + 3 values from a base, a delta of -128..127 apart.
                    if (pos >= stream.Length) throw OrcRle.Ended(_read + n, _read + values.Length);
                    _delta = (sbyte)stream[pos++];
                    _value = OrcRle.ReadVarint(stream, ref pos, _signed);
                    (_left, _literals) = (control + 3, false);
                }
                else (_left, _literals) = (-control, true);
            }
            int take = Math.Min(_left, values.Length - n);
            if (_literals)
            {
                for (int i = 0; i < take; i++) values[n + i] = OrcRle.ReadVarint(stream, ref pos, _signed);
            }
            else
            {
                long value = _value, delta = _delta;
                for (int i = 0; i < take; i++, value += delta) values[n + i] = value;
                _value = value;
            }
            _left -= take;
            n += take;
        }
        _stream = stream;
        _pos = pos;
    }

    private void ReadV2(scoped Span<long> values)
    {
        ReadOnlySpan<byte> stream = _stream;
        int n = 0;
        if (_runAt < _runEnd)
        {
            int rest = Math.Min(_runEnd - _runAt, values.Length);
            _run.Slice(_runAt, rest).CopyTo(values);
            _runAt += rest;
            n = rest;
        }
        int pos = _pos;
        bool signed = _signed;
        while (n < values.Length)
        {
            stream = AtHand(stream, ref pos);
            if (pos >= stream.Length) throw OrcRle.Ended(_read + n, _read + values.Length);
            int header = stream[pos];
            int length;
            if (header >> 6 == 0)
            {
                // Short repeat: 3–10 copies of a 1–8-byte big-endian value.
                int width = ((header >> 3) & 7) + 1;
                length = (header & 7) + 3;
                if (stream.Length - pos - 1 < width) throw OrcRle.Ended(_read + n, _read + values.Length);
                ulong raw = 0;
                for (int i = 1; i <= width; i++) raw = raw << 8 | stream[pos + i];
                pos += 1 + width;
                long value = signed ? Varint.ZigZag(raw) : (long)raw;
                int take = Math.Min(length, values.Length - n);
                values.Slice(n, take).Fill(value);
                n += take;
                if (take < length)
                {
                    _run[..(length - take)].Fill(value);
                    (_runAt, _runEnd) = (0, length - take);
                }
                continue;
            }
            if (stream.Length - pos < 2) throw OrcRle.Ended(_read + n, _read + values.Length);
            length = ((header & 1) << 8 | stream[pos + 1]) + 1;
            // A run is decoded straight into the values when it fits, else (the last one, partly asked for) into the run buffer.
            bool partial = length > values.Length - n;
            Span<long> target = partial ? _run[..length] : values.Slice(n, length);
            pos = (header >> 6) switch
            {
                1 => OrcRle.Direct(stream, pos + 2, OrcRle.Widths[(header >> 1) & 31], target, signed),
                2 => OrcRle.PatchedBase(stream, pos, OrcRle.Widths[(header >> 1) & 31], target),
                _ => OrcRle.Delta(stream, pos + 2, (header >> 1) & 31, target, signed),
            };
            if (partial)
            {
                int take = values.Length - n;
                target[..take].CopyTo(values[n..]);
                (_runAt, _runEnd) = (take, length);
                n += take;
            }
            else n += length;
        }
        _stream = stream;
        _pos = pos;
    }
}
