using System.Numerics;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// ORC's byte run-length encoding (the inverse of <see cref="OrcRle.Bytes"/>), as ORC Java's RunLengthByteWriter
/// writes it: runs of 3–130 copies of a byte, literals of up to 128 bytes; a run of 3 equal bytes ends the literals
/// before it.
/// </summary>
internal sealed class ByteRleWriter(OrcOutStream output)
{
    private const int MinRepeat = 3, MaxLiterals = 128, MaxRepeat = 127 + MinRepeat;

    private readonly byte[] _literals = new byte[MaxLiterals];
    private int _count, _tail;
    private bool _repeat;

    /// <summary>Appends <paramref name="value"/>.</summary>
    public void Write(byte value)
    {
        if (_count == 0)
        {
            _literals[_count++] = value;
            _tail = 1;
        }
        else if (_repeat)
        {
            if (value == _literals[0])
            {
                if (++_count == MaxRepeat) WriteValues();
            }
            else
            {
                WriteValues();
                _literals[_count++] = value;
                _tail = 1;
            }
        }
        else
        {
            _tail = value == _literals[_count - 1] ? _tail + 1 : 1;
            if (_tail == MinRepeat)
            {
                if (_count + 1 == MinRepeat)
                {
                    _repeat = true;
                    _count++;
                }
                else
                {
                    // The literals before the run go out; the run starts.
                    _count -= MinRepeat - 1;
                    WriteValues();
                    _literals[0] = value;
                    _repeat = true;
                    _count = MinRepeat;
                }
            }
            else
            {
                _literals[_count++] = value;
                if (_count == MaxLiterals) WriteValues();
            }
        }
    }

    /// <summary>Writes out the values gathered.</summary>
    public void Flush() => WriteValues();

    private void WriteValues()
    {
        if (_count == 0) return;
        if (_repeat)
        {
            Span<byte> span = output.GetSpan(2);
            span[0] = (byte)(_count - MinRepeat);
            span[1] = _literals[0];
            output.Advance(2);
        }
        else
        {
            output.WriteByte((byte)(sbyte)-_count);
            output.Write(_literals.AsSpan(0, _count));
        }
        _repeat = false;
        _tail = 0;
        _count = 0;
    }
}

/// <summary>
/// ORC's boolean encoding (the inverse of <see cref="OrcRle.Booleans"/>): bits most significant first, 8 to a byte,
/// the bytes run-length encoded; the last byte's unused bits are zero.
/// </summary>
internal sealed class BooleanRleWriter(OrcOutStream output)
{
    private readonly ByteRleWriter _bytes = new(output);
    private int _current, _bits;

    /// <summary>Appends <paramref name="value"/>.</summary>
    public void Write(bool value)
    {
        _current = _current << 1 | (value ? 1 : 0);
        if (++_bits == 8)
        {
            _bytes.Write((byte)_current);
            _current = _bits = 0;
        }
    }

    /// <summary>Writes out the values gathered (a partial byte padded with zeros).</summary>
    public void Flush()
    {
        if (_bits > 0)
        {
            _bytes.Write((byte)(_current << (8 - _bits)));
            _current = _bits = 0;
        }
        _bytes.Flush();
    }
}

/// <summary>
/// ORC's integer run-length encoding version 2 (the inverse of <see cref="IntegerRuns"/>), choosing runs as ORC Java's
/// RunLengthIntegerWriterV2 does: SHORT_REPEAT for 3–10 equal values, DELTA for longer repeats, fixed deltas and
/// monotonic runs, PATCHED_BASE where a few values are much wider than the rest (90th against 100th percentile of the
/// zigzag widths, then 95th against 100th of the base-reduced ones), else DIRECT; runs of up to 512 values. With
/// <paramref name="aligned"/> (ORC Java's default encoding strategy, speed) DIRECT and DELTA widths are rounded up to
/// 1, 2, 4, 8, 16, 24, 32, 40, 48, 56 or 64 bits.
/// </summary>
internal sealed class IntegerRleV2Writer(OrcOutStream output, bool signed, bool aligned = true) : IDisposable
{
    private const int MaxScope = 512, MinRepeat = 3, MaxShortRepeat = 10;
    private const long BaseValueLimit = 1L << 56;

    private enum Run { ShortRepeat, Direct, PatchedBase, Delta }

    private readonly OrcOutStream _output = output;
    private readonly bool _signed = signed, _aligned = aligned;
    private readonly NativeArray<long> _scratch = new(4 * MaxScope);
    private long _prevDelta;
    private int _fixedRunLength, _variableRunLength, _count;
    private Run _encoding;
    private long _fixedDelta, _min;
    private int _zzBits100p, _brBits95p, _brBits100p, _bitsDeltaMax;
    private int _patchWidth, _patchGapWidth, _patchLength;
    private bool _isFixedDelta = true;
    private readonly ulong[] _gapVsPatch = new ulong[MaxScope / 20 + 4];

    /// <summary>The memory the encoder holds (its native scratch and patch list).</summary>
    public long HeldBytes => 8L * _scratch.Capacity + 8L * _gapVsPatch.Length;

    private Span<long> Literals => _scratch.AsSpan(0, MaxScope);

    private Span<long> ZigZagged => _scratch.AsSpan(MaxScope, MaxScope);

    private Span<long> BaseReduced => _scratch.AsSpan(2 * MaxScope, MaxScope);

    private Span<long> AdjustedDeltas => _scratch.AsSpan(3 * MaxScope, MaxScope);

    /// <summary>Appends <paramref name="value"/> (non-negative when the stream is unsigned).</summary>
    public void Write(long value)
    {
        Span<long> literals = Literals;
        if (_count == 0)
        {
            Initialize(value);
            return;
        }
        if (_count == 1)
        {
            _prevDelta = unchecked(value - literals[0]);
            literals[_count++] = value;
            if (value == literals[0]) (_fixedRunLength, _variableRunLength) = (2, 0);
            else (_fixedRunLength, _variableRunLength) = (0, 2);
            return;
        }
        long currentDelta = unchecked(value - literals[_count - 1]);
        if (_prevDelta == 0 && currentDelta == 0)
        {
            // A run of equal values.
            literals[_count++] = value;
            if (_variableRunLength > 0) _fixedRunLength = 2;
            _fixedRunLength++;
            // Equal values at the end of a variable run: the variable run goes out, the equal ones start the next.
            if (_fixedRunLength >= MinRepeat && _variableRunLength > 0)
            {
                _count -= MinRepeat;
                _variableRunLength -= MinRepeat - 1;
                Span<long> tail = stackalloc long[MinRepeat];
                literals.Slice(_count, MinRepeat).CopyTo(tail);
                DetermineEncoding();
                WriteValues();
                foreach (long l in tail) literals[_count++] = l;
            }
            if (_fixedRunLength == MaxScope)
            {
                _encoding = Run.Delta;
                _isFixedDelta = true;
                WriteValues();
            }
            return;
        }
        // A value unlike the one before: a run of equal values before it goes out.
        if (_fixedRunLength >= MinRepeat)
        {
            if (_fixedRunLength <= MaxShortRepeat) _encoding = Run.ShortRepeat;
            else
            {
                _encoding = Run.Delta;
                _isFixedDelta = true;
            }
            WriteValues();
        }
        if (_fixedRunLength is > 0 and < MinRepeat && value != literals[_count - 1])
        {
            _variableRunLength = _fixedRunLength;
            _fixedRunLength = 0;
        }
        if (_count == 0)
        {
            Initialize(value);
            return;
        }
        _prevDelta = unchecked(value - literals[_count - 1]);
        literals[_count++] = value;
        if (++_variableRunLength == MaxScope)
        {
            DetermineEncoding();
            WriteValues();
        }
    }

    /// <summary>Writes out the values gathered.</summary>
    public void Flush()
    {
        if (_count == 0) return;
        if (_variableRunLength != 0)
        {
            DetermineEncoding();
            WriteValues();
        }
        else if (_fixedRunLength != 0)
        {
            if (_fixedRunLength < MinRepeat)
            {
                _variableRunLength = _fixedRunLength;
                _fixedRunLength = 0;
                DetermineEncoding();
            }
            else if (_fixedRunLength <= MaxShortRepeat) _encoding = Run.ShortRepeat;
            else
            {
                _encoding = Run.Delta;
                _isFixedDelta = true;
            }
            WriteValues();
        }
    }

    private void Initialize(long value)
    {
        Literals[_count++] = value;
        _fixedRunLength = 1;
        _variableRunLength = 1;
    }

    private void DetermineEncoding()
    {
        Span<long> literals = Literals[.._count];
        if (_count <= MinRepeat)
        {
            PrepareDirectOrPatchedBase();
            _encoding = Run.Direct;
            return;
        }
        bool increasing = true, decreasing = true;
        _isFixedDelta = true;
        _min = literals[0];
        long max = literals[0];
        long initialDelta = unchecked(literals[1] - literals[0]), currentDelta = 0, deltaMax = 0;
        Span<long> deltas = AdjustedDeltas;
        deltas[0] = initialDelta;
        for (int i = 1; i < literals.Length; i++)
        {
            long l1 = literals[i], l0 = literals[i - 1];
            currentDelta = unchecked(l1 - l0);
            _min = Math.Min(_min, l1);
            max = Math.Max(max, l1);
            increasing &= l0 <= l1;
            decreasing &= l0 >= l1;
            _isFixedDelta &= currentDelta == initialDelta;
            if (i > 1)
            {
                // Java's Math.abs: the magnitude of long.MinValue stays negative (all 64 bits).
                deltas[i - 1] = currentDelta == long.MinValue ? long.MinValue : Math.Abs(currentDelta);
                deltaMax = Math.Max(deltaMax, deltas[i - 1]);
            }
        }
        // Values too far apart to subtract: DIRECT (cheaper than checking for patches).
        if (!SafeSubtract(max, _min))
        {
            PrepareDirectOrPatchedBase();
            _encoding = Run.Direct;
            return;
        }
        if (_min == max)
        {
            _fixedDelta = 0;
            _encoding = Run.Delta;
            return;
        }
        if (_isFixedDelta)
        {
            _fixedDelta = currentDelta;
            _encoding = Run.Delta;
            return;
        }
        // A first delta of 0 cannot carry the sign of the others.
        if (initialDelta != 0)
        {
            _bitsDeltaMax = ClosestNumBits(deltaMax);
            if (increasing || decreasing)
            {
                _encoding = Run.Delta;
                return;
            }
        }
        Span<long> zigzagged = PrepareDirectOrPatchedBase();
        int zzBits90p = PercentileBits(zigzagged, 0.9);
        if (_zzBits100p - zzBits90p > 1)
        {
            Span<long> reduced = BaseReduced[.._count];
            for (int i = 0; i < reduced.Length; i++) reduced[i] = literals[i] - _min;
            _brBits95p = PercentileBits(reduced, 0.95);
            _brBits100p = PercentileBits(reduced, 1.0);
            // (Java's Math.abs(min) < 2^56, without its long.MinValue case, whose base would not fit the header)
            if (_brBits100p - _brBits95p != 0 && _min > -BaseValueLimit && _min < BaseValueLimit)
            {
                _encoding = Run.PatchedBase;
                PreparePatchedBlob();
            }
            else _encoding = Run.Direct;
        }
        else _encoding = Run.Direct;
    }

    private Span<long> PrepareDirectOrPatchedBase()
    {
        Span<long> literals = Literals[.._count];
        Span<long> zigzagged = literals;
        if (_signed)
        {
            zigzagged = ZigZagged[.._count];
            for (int i = 0; i < literals.Length; i++) zigzagged[i] = (long)Varint.ToZigZag(literals[i]);
        }
        _zzBits100p = PercentileBits(zigzagged, 1.0);
        return zigzagged;
    }

    private void PreparePatchedBlob()
    {
        long mask = (1L << _brBits95p) - 1;
        _patchWidth = ClosestFixedBits(_brBits100p - _brBits95p);
        // A 64-bit patch could not share a word with its gap.
        if (_patchWidth == 64)
        {
            _patchWidth = 56;
            _brBits95p = 8;
            mask = (1L << _brBits95p) - 1;
        }
        Span<long> reduced = BaseReduced[.._count];
        Span<int> gaps = stackalloc int[MaxScope / 20 + 1];
        Span<long> patches = stackalloc long[MaxScope / 20 + 1];
        int n = 0, prev = 0, maxGap = 0;
        for (int i = 0; i < reduced.Length; i++)
        {
            if (reduced[i] > mask)
            {
                int gap = i - prev;
                maxGap = Math.Max(maxGap, gap);
                prev = i;
                gaps[n] = gap;
                patches[n++] = (long)((ulong)reduced[i] >> _brBits95p);
                reduced[i] &= mask;
            }
        }
        _patchLength = n;
        _patchGapWidth = maxGap == 0 && n != 0 ? 1 : ClosestNumBits(maxGap);
        // Gaps of more than 255 take entries of their own (gap 255, patch 0) before them.
        if (_patchGapWidth > 8)
        {
            _patchGapWidth = 8;
            _patchLength += maxGap == 511 ? 2 : 1;
        }
        int g = 0;
        for (int i = 0; i < _patchLength; i++)
        {
            long gap = gaps[g], patch = patches[g];
            g++;
            while (gap > 255)
            {
                _gapVsPatch[i++] = 255UL << _patchWidth;
                gap -= 255;
            }
            _gapVsPatch[i] = (ulong)gap << _patchWidth | (ulong)patch;
        }
    }

    private void WriteValues()
    {
        if (_count != 0)
        {
            switch (_encoding)
            {
                case Run.ShortRepeat: WriteShortRepeat(); break;
                case Run.Direct: WriteDirect(); break;
                case Run.PatchedBase: WritePatchedBase(); break;
                default: WriteDelta(); break;
            }
        }
        Clear();
    }

    private void WriteShortRepeat()
    {
        ulong value = _signed ? Varint.ToZigZag(Literals[0]) : (ulong)Literals[0];
        int bytes = (ClosestNumBits((long)value) + 7) >> 3;
        Span<byte> span = _output.GetSpan(1 + bytes);
        span[0] = (byte)(((bytes - 1) << 3) | (_fixedRunLength - MinRepeat));
        for (int i = 0; i < bytes; i++) span[1 + i] = (byte)(value >> ((bytes - 1 - i) * 8));
        _output.Advance(1 + bytes);
        _fixedRunLength = 0;
    }

    private void WriteDirect()
    {
        int width = _zzBits100p;
        if (_aligned) width = ClosestAlignedFixedBits(width);
        _variableRunLength--;
        Header(1, EncodeBitWidth(width) << 1, _variableRunLength);
        Pack(_signed ? ZigZagged[.._count] : Literals[.._count], width);
        _variableRunLength = 0;
    }

    private void WritePatchedBase()
    {
        int width = _brBits95p;
        _variableRunLength--;
        Header(2, EncodeBitWidth(width) << 1, _variableRunLength);
        bool negative = _min < 0;
        long @base = negative ? -_min : _min;
        int baseWidth = ClosestNumBits(@base) + 1;
        int baseBytes = (baseWidth + 7) / 8;
        if (negative) @base |= 1L << (baseBytes * 8 - 1);
        Span<byte> span = _output.GetSpan(2 + baseBytes);
        span[0] = (byte)(((baseBytes - 1) << 5) | EncodeBitWidth(_patchWidth));
        span[1] = (byte)(((_patchGapWidth - 1) << 5) | _patchLength);
        for (int i = 0; i < baseBytes; i++) span[2 + i] = (byte)((ulong)@base >> ((baseBytes - 1 - i) * 8));
        _output.Advance(2 + baseBytes);
        Pack(BaseReduced[.._count], ClosestFixedBits(width));
        PackUnsigned(_gapVsPatch.AsSpan(0, _patchLength), ClosestFixedBits(_patchGapWidth + _patchWidth));
        _variableRunLength = 0;
    }

    private void WriteDelta()
    {
        int length, widthCode = 0, width = _bitsDeltaMax;
        if (_aligned) width = ClosestAlignedFixedBits(width);
        if (_isFixedDelta)
        {
            if (_fixedRunLength > MinRepeat)
            {
                length = _fixedRunLength - 1;
                _fixedRunLength = 0;
            }
            else
            {
                length = _variableRunLength - 1;
                _variableRunLength = 0;
            }
        }
        else
        {
            // (a width of 1 is written as 2)
            if (width == 1) width = 2;
            widthCode = EncodeBitWidth(width) << 1;
            length = _variableRunLength - 1;
            _variableRunLength = 0;
        }
        Header(3, widthCode, length);
        Span<byte> span = _output.GetSpan(2 * Varint.MaxLength);
        long first = Literals[0];
        int n = Varint.Write(span, _signed ? Varint.ToZigZag(first) : (ulong)first);
        n += Varint.Write(span[n..], Varint.ToZigZag(_isFixedDelta ? _fixedDelta : AdjustedDeltas[0]));
        _output.Advance(n);
        if (!_isFixedDelta) Pack(AdjustedDeltas.Slice(1, _count - 2), width);
    }

    // The two header bytes of a run other than a short repeat: its kind, width code and length − 1 (9 bits).
    private void Header(int kind, int widthCode, int length)
    {
        Span<byte> span = _output.GetSpan(2);
        span[0] = (byte)((kind << 6) | widthCode | ((length >> 8) & 1));
        span[1] = (byte)length;
        _output.Advance(2);
    }

    private void Pack(ReadOnlySpan<long> values, int width) =>
        PackUnsigned(System.Runtime.InteropServices.MemoryMarshal.Cast<long, ulong>(values), width);

    private void PackUnsigned(ReadOnlySpan<ulong> values, int width)
    {
        int bytes = (int)BitUnpackingMsb.PackedBytes(values.Length, width);
        if (bytes == 0) return;
        Span<byte> span = _output.GetSpan(bytes);
        BitPackingMsb.Pack(values, width, span);
        _output.Advance(bytes);
    }

    private void Clear()
    {
        _count = 0;
        _prevDelta = 0;
        _fixedDelta = 0;
        _zzBits100p = _brBits95p = _brBits100p = _bitsDeltaMax = 0;
        _patchGapWidth = _patchLength = _patchWidth = 0;
        _min = 0;
        _isFixedDelta = true;
    }

    private static bool SafeSubtract(long left, long right) => (left ^ right) >= 0 || (left ^ unchecked(left - right)) >= 0;

    /// <summary>The widths (1–64, as encoded) <paramref name="p"/> of the values fit, as ORC Java's percentileBits counts them.</summary>
    private static int PercentileBits(ReadOnlySpan<long> values, double p)
    {
        Span<int> histogram = stackalloc int[32];
        foreach (long value in values) histogram[EncodeBitWidth(NumBits(value))]++;
        int left = (int)(values.Length * (1.0 - p));
        for (int i = 31; i >= 0; i--)
        {
            left -= histogram[i];
            if (left < 0) return DecodeBitWidth(i);
        }
        return 0;
    }

    private static int NumBits(long value) => 64 - BitOperations.LeadingZeroCount((ulong)value);

    private static int ClosestNumBits(long value) => ClosestFixedBits(NumBits(value));

    /// <summary>The width of the 5-bit width codes that holds <paramref name="n"/> bits (0 counts as 1).</summary>
    internal static int ClosestFixedBits(int n) => n switch
    {
        0 => 1,
        <= 24 => n,
        <= 26 => 26,
        <= 28 => 28,
        <= 30 => 30,
        <= 32 => 32,
        <= 40 => 40,
        <= 48 => 48,
        <= 56 => 56,
        _ => 64,
    };

    private static int ClosestAlignedFixedBits(int n) => n switch
    {
        <= 1 => 1,
        <= 2 => 2,
        <= 4 => 4,
        <= 8 => 8,
        <= 16 => 16,
        <= 24 => 24,
        <= 32 => 32,
        <= 40 => 40,
        <= 48 => 48,
        <= 56 => 56,
        _ => 64,
    };

    /// <summary>The 5-bit code of the width that holds <paramref name="n"/> bits.</summary>
    internal static int EncodeBitWidth(int n) => ClosestFixedBits(n) switch
    {
        int w and <= 24 => w - 1,
        26 => 24,
        28 => 25,
        30 => 26,
        32 => 27,
        40 => 28,
        48 => 29,
        56 => 30,
        _ => 31,
    };

    private static int DecodeBitWidth(int code) => OrcRle.Widths[code];

    public void Dispose() => _scratch.Dispose();
}
