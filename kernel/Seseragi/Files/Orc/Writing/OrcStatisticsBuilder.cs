using System.Globalization;
using System.Numerics;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>What a column's statistics hold beyond counts (<c>ColumnStatistics</c>' typed member).</summary>
internal enum OrcStatisticsKind
{
    /// <summary>Counts only (structs, the root).</summary>
    Plain,
    Integer,
    Double,
    String,
    Binary,
    Boolean,
    Decimal,
    Date,
    Timestamp,
    /// <summary>Lists and maps: children per value.</summary>
    Collection,
}

/// <summary>
/// A column's statistics over a stripe or the file, gathered as ORC Java's writer (ORC_14) gathers them and stored as
/// it stores them: values and nulls always, the bytes the column's streams take when any; integers' minimum, maximum
/// and sum (none once it overflows); doubles' minimum, maximum and sum as ORC Java compares them (a NaN first stays the
/// minimum and maximum: nothing compares below or above it); strings' minimum and maximum in UTF-8 byte order (one
/// longer than 1024 bytes kept cut, as a lower or upper bound) and summed lengths; binaries' summed lengths; booleans'
/// trues; decimals' minimum, maximum and sum as text without trailing fractional zeros, the sum as HiveDecimal adds
/// (past 38 digits its fraction rounded half up to fit, none once its whole part passes 38 digits); dates' days;
/// timestamps' instants in milliseconds with the nanoseconds below them stored plus one (left out at their defaults: 0
/// for the minimum, 999999 for the maximum); lists' and maps' children per value (ORC Java 2.2 stores the size of its
/// batches there instead). As ORC Java, a column without values still gets its typed member, with a zero sum where it
/// has one (strings aside). Bounds are copied when they change: a builder holds no reference to the data.
/// </summary>
internal sealed class OrcStatisticsBuilder(OrcStatisticsKind kind) : IDisposable
{
    /// <summary>The most bytes of a string bound kept (ORC Java's MAX_BYTES_RECORDED).</summary>
    public const int MaxStringBytes = 1024;

    public OrcStatisticsKind Kind { get; } = kind;

    /// <summary>The values that are not null.</summary>
    public ulong Values { get; private set; }

    public bool HasNull { get; private set; }

    /// <summary>The bytes the column's streams take in the file.</summary>
    public ulong BytesOnDisk { get; private set; }

    // Integers, dates (days), collections (children: minimum, maximum, total in _sum).
    private long _min, _max, _sum;
    private bool _sumOverflowed;
    // Doubles: _hasRange once a value came. And as Iceberg's writers gather them (not stored in the file): NaN values
    // counted, the others' range in Java's total order (-0.0 below 0.0).
    private double _dmin, _dmax, _dsum, _fmin, _fmax;
    private bool _hasRange, _hasNumbers;
    private ulong _nanCount;
    // Strings: whether a value came, the bounds' bytes (native, rewritten where they change), whether each is a cut bound.
    private NativeBufferWriter? _smin, _smax;
    private bool _hasStrings, _lowerCut, _upperCut;
    // Decimals: unscaled values at the column's scale; the sum at it while it stays exact below 38 digits, else as a
    // HiveDecimal of its own scale (_bigSum).
    private Int128 _decMin, _decMax, _decSum;
    private int _scale, _bigScale;
    private BigInteger? _bigSum;
    // Timestamps: milliseconds and the nanoseconds below them.
    private int _minNanos, _maxNanos;

    /// <summary>A null slot (of a parent with a value).</summary>
    public void AddNull() => HasNull = true;

    /// <summary>Adds the bytes of a stream of the column.</summary>
    public void AddBytesOnDisk(long bytes) => BytesOnDisk += (ulong)bytes;

    /// <summary>A value of a column with counts only.</summary>
    public void Add() => Values++;

    /// <summary><paramref name="count"/> values of a column with counts only.</summary>
    public void AddValues(int count) => Values += (ulong)count;

    /// <summary>Integer values: as <see cref="Add(long)"/> of each in turn (their bounds found with vectors, the sum added in order).</summary>
    public void AddIntegers(ReadOnlySpan<long> values)
    {
        if (values.IsEmpty) return;
        MinMax.Integers(values, out long min, out long max);
        int i = 0;
        if (Values == 0)
        {
            (_min, _max, _sum) = (min, max, values[0]);
            i = 1;
        }
        else
        {
            if (min < _min) _min = min;
            if (max > _max) _max = max;
        }
        Values += (ulong)values.Length;
        if (_sumOverflowed) return;
        long total = _sum;
        for (; i < values.Length; i++)
        {
            long value = values[i], sum = unchecked(total + value);
            // Overflow: both addends of one sign, the sum of the other.
            if (((total ^ sum) & (value ^ sum)) < 0)
            {
                _sumOverflowed = true;
                return;
            }
            total = sum;
        }
        _sum = total;
    }

    public void Add(long value)
    {
        if (Values++ == 0)
        {
            _min = _max = _sum = value;
            return;
        }
        if (value < _min) _min = value;
        else if (value > _max) _max = value;
        if (!_sumOverflowed)
        {
            long sum = unchecked(_sum + value);
            // Overflow: both addends of one sign, the sum of the other.
            if (((_sum ^ sum) & (value ^ sum)) < 0) _sumOverflowed = true;
            else _sum = sum;
        }
    }

    /// <summary>The NaN values of a float or double column (not stored in the file).</summary>
    public ulong NanCount => _nanCount;

    /// <summary>The range of a float or double column's values other than NaN, -0.0 below 0.0 (not stored in the file); null without one.</summary>
    public (double Min, double Max)? NumberRange => _hasNumbers ? (_fmin, _fmax) : null;

    public void Add(double value)
    {
        Values++;
        _dsum += value;
        if (double.IsNaN(value)) _nanCount++;
        else if (!_hasNumbers) (_fmin, _fmax, _hasNumbers) = (value, value, true);
        else
        {
            if (TotalLess(value, _fmin)) _fmin = value;
            if (TotalLess(_fmax, value)) _fmax = value;
        }
        if (!_hasRange)
        {
            _dmin = _dmax = value;
            _hasRange = true;
        }
        else if (value < _dmin) _dmin = value;
        else if (value > _dmax) _dmax = value;
    }

    // Java's Double.compare below NaN: -0.0 before 0.0.
    private static bool TotalLess(double a, double b) => a < b || (a == b && BitConverter.DoubleToInt64Bits(a) < BitConverter.DoubleToInt64Bits(b));

    /// <summary>A boolean value.</summary>
    public void Add(bool value)
    {
        Values++;
        if (value) _sum++;
    }

    /// <summary>A string value (its UTF-8 bytes): the bounds as ORC Java's StringStatisticsImpl keeps them.</summary>
    public void AddString(ReadOnlySpan<byte> value)
    {
        AddStrings(1, value.Length);
        AddStringBound(value);
    }

    /// <summary><paramref name="count"/> string values of <paramref name="bytes"/> bytes in all (their bounds taken by <see cref="AddStringBound"/>).</summary>
    public void AddStrings(int count, long bytes)
    {
        Values += (ulong)count;
        _sum += bytes;
    }

    /// <summary>The bytes of the string values (their summed lengths).</summary>
    public long StringBytes => _sum;

    /// <summary>
    /// A string value's bytes against the bounds, as ORC Java's StringStatisticsImpl takes them: a bound cut past 1024
    /// bytes is what later values compare with, so with such values the bounds depend on their order.
    /// </summary>
    public void AddStringBound(ReadOnlySpan<byte> value)
    {
        if (!_hasStrings)
        {
            _hasStrings = true;
            _lowerCut = SetLower(value);
            _upperCut = SetUpper(value);
        }
        else if (StringMin.SequenceCompareTo(value) > 0) _lowerCut = SetLower(value);
        else if (StringMax.SequenceCompareTo(value) < 0) _upperCut = SetUpper(value);

        // The minimum: the value or, past 1024 bytes, its longest prefix within them ending on a character; whether cut.
        bool SetLower(ReadOnlySpan<byte> value)
        {
            bool cut = value.Length > MaxStringBytes;
            Put(ref _smin, cut ? value[..CharacterEnd(value, MaxStringBytes)] : value);
            return cut;
        }

        // The maximum: the value or, past 1024 bytes, a bound above it (UpperBound); whether cut.
        bool SetUpper(ReadOnlySpan<byte> value)
        {
            if (value.Length <= MaxStringBytes)
            {
                Put(ref _smax, value);
                return false;
            }
            Span<byte> bound = stackalloc byte[MaxStringBytes + 4];
            Put(ref _smax, bound[..UpperBound(value, bound)]);
            return true;
        }
    }

    private ReadOnlySpan<byte> StringMin => _smin!.WrittenSpan;

    private ReadOnlySpan<byte> StringMax => _smax!.WrittenSpan;

    private static void Put(ref NativeBufferWriter? bound, ReadOnlySpan<byte> bytes)
    {
        bound ??= new NativeBufferWriter(64);
        bound.ResetWrittenCount();
        bytes.CopyTo(bound.GetSpan(bytes.Length));
        bound.Advance(bytes.Length);
    }

    /// <summary>A binary value of <paramref name="length"/> bytes.</summary>
    public void AddBinary(int length)
    {
        Values++;
        _sum += length;
    }

    /// <summary>A decimal's unscaled value at the column's scale <paramref name="scale"/>.</summary>
    public void AddDecimal(Int128 unscaled, int scale)
    {
        _scale = scale;
        if (Values++ == 0)
        {
            _decMin = _decMax = _decSum = unscaled;
            return;
        }
        if (unscaled < _decMin) _decMin = unscaled;
        else if (unscaled > _decMax) _decMax = unscaled;
        AddToSum(unscaled, scale);
    }

    // Adds a decimal to the sum: exactly at the column's scale while that stays below 38 digits; else as HiveDecimal does.
    private void AddToSum(Int128 unscaled, int scale)
    {
        if (_sumOverflowed) return;
        if (_bigSum is null && scale == _scale)
        {
            Int128 sum = unchecked(_decSum + unscaled);
            bool wrapped = ((_decSum ^ sum) & (unscaled ^ sum)) < 0;
            if (!wrapped && Int128.Abs(sum) < MaxDecimal)
            {
                _decSum = sum;
                return;
            }
        }
        (BigInteger a, int aScale) = _bigSum is BigInteger big ? (big, _bigScale) : ((BigInteger)_decSum, _scale);
        if (HiveAdd(a, aScale, (BigInteger)unscaled, scale) is (BigInteger u, int s))
        {
            _bigSum = u;
            _bigScale = s;
        }
        else _sumOverflowed = true;
    }

    /// <summary>
    /// The sum of two decimals as HiveDecimal gives it: exact, trailing fractional zeros dropped; past 38 digits the
    /// fraction rounded half up (away from zero) to fit them; null when its whole part takes more than 38 digits.
    /// </summary>
    internal static (BigInteger Unscaled, int Scale)? HiveAdd(BigInteger a, int aScale, BigInteger b, int bScale)
    {
        int scale = Math.Max(aScale, bScale);
        BigInteger sum = a * BigInteger.Pow(10, scale - aScale) + b * BigInteger.Pow(10, scale - bScale);
        (sum, scale) = Trimmed(sum, scale);
        int digits = BigInteger.Abs(sum).IsZero ? 1 : BigInteger.Abs(sum).ToString(CultureInfo.InvariantCulture).Length;
        if (digits <= 38) return (sum, scale);
        int whole = digits - scale;
        if (whole > 38) return null;
        int drop = scale - (38 - whole);
        BigInteger divisor = BigInteger.Pow(10, drop);
        BigInteger quotient = BigInteger.DivRem(BigInteger.Abs(sum), divisor, out BigInteger remainder);
        if (remainder * 2 >= divisor) quotient += 1;
        return Trimmed(sum.Sign < 0 ? -quotient : quotient, scale - drop);

        static (BigInteger, int) Trimmed(BigInteger value, int scale)
        {
            while (scale > 0 && !value.IsZero && (value % 10).IsZero)
            {
                value /= 10;
                scale--;
            }
            return (value.IsZero ? BigInteger.Zero : value, value.IsZero ? 0 : scale);
        }
    }

    private string DecimalSumText() => _bigSum is BigInteger big ? DecimalText(big, _bigScale) : DecimalText(_decSum, _scale);

    /// <summary>A timestamp: <paramref name="millis"/> from 1970 (floored) and the nanoseconds below them (0–999999).</summary>
    public void AddTimestamp(long millis, int nanos)
    {
        if (Values++ == 0)
        {
            (_min, _minNanos, _max, _maxNanos) = (millis, nanos, millis, nanos);
            return;
        }
        if (millis < _min || (millis == _min && nanos < _minNanos)) (_min, _minNanos) = (millis, nanos);
        if (millis > _max || (millis == _max && nanos > _maxNanos)) (_max, _maxNanos) = (millis, nanos);
    }

    /// <summary>A list or map of <paramref name="children"/> entries.</summary>
    public void AddCollection(long children)
    {
        if (Values++ == 0) (_min, _max, _sum) = (children, children, 0);
        _min = Math.Min(_min, children);
        _max = Math.Max(_max, children);
        _sum += children;
    }

    public void Dispose()
    {
        _smin?.Dispose();
        _smax?.Dispose();
    }

    /// <summary>Takes in a stripe's statistics (the file's are the merge of its stripes').</summary>
    public void Merge(OrcStatisticsBuilder other)
    {
        HasNull |= other.HasNull;
        BytesOnDisk += other.BytesOnDisk;
        if (other.Values == 0) return;
        bool first = Values == 0;
        ulong values = Values + other.Values;
        switch (Kind)
        {
            case OrcStatisticsKind.Integer:
            case OrcStatisticsKind.Date:
                if (first) (_min, _max, _sum, _sumOverflowed) = (other._min, other._max, other._sum, other._sumOverflowed);
                else
                {
                    _min = Math.Min(_min, other._min);
                    _max = Math.Max(_max, other._max);
                    if (_sumOverflowed || other._sumOverflowed) _sumOverflowed = true;
                    else
                    {
                        long sum = unchecked(_sum + other._sum);
                        if (((_sum ^ sum) & (other._sum ^ sum)) < 0) _sumOverflowed = true;
                        else _sum = sum;
                    }
                }
                break;
            case OrcStatisticsKind.Double:
                _dsum += other._dsum;
                _nanCount += other._nanCount;
                if (other._hasNumbers)
                {
                    if (!_hasNumbers) (_fmin, _fmax, _hasNumbers) = (other._fmin, other._fmax, true);
                    else
                    {
                        if (TotalLess(other._fmin, _fmin)) _fmin = other._fmin;
                        if (TotalLess(_fmax, other._fmax)) _fmax = other._fmax;
                    }
                }
                if (other._hasRange)
                {
                    if (!_hasRange) (_dmin, _dmax, _hasRange) = (other._dmin, other._dmax, true);
                    else
                    {
                        if (other._dmin < _dmin) _dmin = other._dmin;
                        if (other._dmax > _dmax) _dmax = other._dmax;
                    }
                }
                break;
            case OrcStatisticsKind.String:
                if (other._hasStrings)
                {
                    if (!_hasStrings || other.StringMin.SequenceCompareTo(StringMin) < 0)
                    {
                        Put(ref _smin, other.StringMin);
                        _lowerCut = other._lowerCut;
                    }
                    if (!_hasStrings || other.StringMax.SequenceCompareTo(StringMax) > 0)
                    {
                        Put(ref _smax, other.StringMax);
                        _upperCut = other._upperCut;
                    }
                    _hasStrings = true;
                }
                _sum += other._sum;
                break;
            case OrcStatisticsKind.Binary:
            case OrcStatisticsKind.Boolean:
                _sum += other._sum;
                break;
            case OrcStatisticsKind.Decimal:
                _scale = other._scale;
                if (first)
                {
                    (_decMin, _decMax, _decSum, _sumOverflowed) = (other._decMin, other._decMax, other._decSum, other._sumOverflowed);
                    (_bigSum, _bigScale) = (other._bigSum, other._bigScale);
                }
                else
                {
                    if (other._decMin < _decMin) _decMin = other._decMin;
                    if (other._decMax > _decMax) _decMax = other._decMax;
                    if (other._sumOverflowed) _sumOverflowed = true;
                    else if (other._bigSum is BigInteger big)
                    {
                        if (!_sumOverflowed)
                        {
                            (BigInteger a, int aScale) = _bigSum is BigInteger mine ? (mine, _bigScale) : ((BigInteger)_decSum, _scale);
                            if (HiveAdd(a, aScale, big, other._bigScale) is (BigInteger u, int sc)) (_bigSum, _bigScale) = (u, sc);
                            else _sumOverflowed = true;
                        }
                    }
                    else AddToSum(other._decSum, other._scale);
                }
                break;
            case OrcStatisticsKind.Timestamp:
                if (first) (_min, _minNanos, _max, _maxNanos) = (other._min, other._minNanos, other._max, other._maxNanos);
                else
                {
                    if (other._min < _min || (other._min == _min && other._minNanos < _minNanos)) (_min, _minNanos) = (other._min, other._minNanos);
                    if (other._max > _max || (other._max == _max && other._maxNanos > _maxNanos)) (_max, _maxNanos) = (other._max, other._maxNanos);
                }
                break;
            case OrcStatisticsKind.Collection:
                if (first) (_min, _max) = (other._min, other._max);
                else
                {
                    _min = Math.Min(_min, other._min);
                    _max = Math.Max(_max, other._max);
                }
                _sum += other._sum;
                break;
        }
        Values = values;
    }

    /// <summary>Empties it (for the next stripe).</summary>
    public void Reset()
    {
        Values = 0;
        HasNull = false;
        BytesOnDisk = 0;
        _min = _max = _sum = 0;
        _sumOverflowed = _hasRange = _hasNumbers = _hasStrings = _lowerCut = _upperCut = false;
        _dmin = _dmax = _dsum = _fmin = _fmax = 0;
        _nanCount = 0;
        _decMin = _decMax = _decSum = 0;
        _bigSum = null;
        _bigScale = 0;
        _minNanos = _maxNanos = 0;
    }

    /// <summary>Writes the statistics as a <c>ColumnStatistics</c> message, field <paramref name="field"/> of the message being written.</summary>
    public void Write(ProtobufWriter writer, int field)
    {
        int message = writer.Begin(field);
        writer.Varint(1, Values);
        bool any = Values > 0;
        switch (Kind)
        {
            case OrcStatisticsKind.Integer:
                {
                    int s = writer.Begin(2);
                    if (any)
                    {
                        writer.SInt64(1, _min);
                        writer.SInt64(2, _max);
                    }
                    if (!_sumOverflowed) writer.SInt64(3, _sum);
                    writer.End(s);
                    break;
                }
            case OrcStatisticsKind.Double:
                {
                    int s = writer.Begin(3);
                    if (_hasRange)
                    {
                        writer.Double(1, _dmin);
                        writer.Double(2, _dmax);
                    }
                    writer.Double(3, _dsum);
                    writer.End(s);
                    break;
                }
            case OrcStatisticsKind.String:
                {
                    int s = writer.Begin(4);
                    if (_hasStrings)
                    {
                        if (!_lowerCut) writer.Bytes(1, StringMin);
                        if (!_upperCut) writer.Bytes(2, StringMax);
                        writer.SInt64(3, _sum);
                        if (_lowerCut) writer.Bytes(4, StringMin);
                        if (_upperCut) writer.Bytes(5, StringMax);
                    }
                    writer.End(s);
                    break;
                }
            case OrcStatisticsKind.Boolean:
                {
                    int s = writer.Begin(5);
                    writer.Packed(1, [(ulong)_sum]);
                    writer.End(s);
                    break;
                }
            case OrcStatisticsKind.Decimal:
                {
                    int s = writer.Begin(6);
                    if (any)
                    {
                        writer.String(1, DecimalText(_decMin, _scale));
                        writer.String(2, DecimalText(_decMax, _scale));
                    }
                    if (!_sumOverflowed) writer.String(3, DecimalSumText());
                    writer.End(s);
                    break;
                }
            case OrcStatisticsKind.Date:
                {
                    int s = writer.Begin(7);
                    if (any)
                    {
                        writer.SInt64(1, _min);
                        writer.SInt64(2, _max);
                    }
                    writer.End(s);
                    break;
                }
            case OrcStatisticsKind.Binary:
                {
                    int s = writer.Begin(8);
                    writer.SInt64(1, _sum);
                    writer.End(s);
                    break;
                }
            case OrcStatisticsKind.Timestamp:
                {
                    int s = writer.Begin(9);
                    if (any)
                    {
                        writer.SInt64(3, _min);
                        writer.SInt64(4, _max);
                        if (_minNanos != 0) writer.Int64(5, _minNanos + 1);
                        if (_maxNanos != 999_999) writer.Int64(6, _maxNanos + 1);
                    }
                    writer.End(s);
                    break;
                }
        }
        writer.Bool(10, HasNull);
        if (BytesOnDisk != 0) writer.Varint(11, BytesOnDisk);
        if (Kind == OrcStatisticsKind.Collection && any)
        {
            int s = writer.Begin(12);
            writer.Varint(1, (ulong)_min);
            writer.Varint(2, (ulong)_max);
            writer.Varint(3, (ulong)_sum);
            writer.End(s);
        }
        writer.End(message);
    }

    /// <summary>The statistics as the reader keeps them (for the writer's result).</summary>
    public OrcColumnStatistics ToStatistics()
    {
        bool any = Values > 0;
        var statistics = new OrcColumnStatistics { Values = Values, HasNull = HasNull };
        // (sums as written: an integer's unless it overflowed, a double's always)
        if (Kind == OrcStatisticsKind.Integer && !_sumOverflowed) statistics = statistics with { IntSum = _sum };
        if (Kind == OrcStatisticsKind.Double) statistics = statistics with { DoubleSum = _dsum };
        return Kind switch
        {
            OrcStatisticsKind.Integer when any => statistics with { IntMin = _min, IntMax = _max },
            OrcStatisticsKind.Double when _hasRange => statistics with { DoubleMin = _dmin, DoubleMax = _dmax },
            OrcStatisticsKind.String when _hasStrings => statistics with
            {
                StringMin = _lowerCut ? null : StringMin.ToArray(),
                StringMax = _upperCut ? null : StringMax.ToArray(),
                StringLower = _lowerCut ? StringMin.ToArray() : null,
                StringUpper = _upperCut ? StringMax.ToArray() : null,
            },
            OrcStatisticsKind.Boolean => statistics with { Buckets = [(ulong)_sum] },
            OrcStatisticsKind.Decimal when any => statistics with { DecimalMin = DecimalText(_decMin, _scale), DecimalMax = DecimalText(_decMax, _scale) },
            OrcStatisticsKind.Date when any => statistics with { DateMin = (int)_min, DateMax = (int)_max },
            OrcStatisticsKind.Timestamp when any => statistics with
            {
                TimestampMinUtc = _min,
                TimestampMaxUtc = _max,
                TimestampMinNanos = _minNanos == 0 ? null : _minNanos + 1,
                TimestampMaxNanos = _maxNanos == 999_999 ? null : _maxNanos + 1,
            },
            _ => statistics,
        };
    }

    // 10^38: decimal sums must stay below it (HiveDecimal's 38 digits).
    private static readonly Int128 MaxDecimal = Int128.Parse("100000000000000000000000000000000000000", CultureInfo.InvariantCulture);

    /// <summary>A decimal as HiveDecimal writes it: plain digits, the fraction's trailing zeros left out (and its point with them).</summary>
    internal static string DecimalText(Int128 unscaled, int scale) => DecimalText(unscaled < 0, (unscaled < 0 ? -(UInt128)unscaled : (UInt128)unscaled).ToString(CultureInfo.InvariantCulture), scale);

    /// <inheritdoc cref="DecimalText(Int128, int)"/>
    internal static string DecimalText(BigInteger unscaled, int scale) => DecimalText(unscaled.Sign < 0, BigInteger.Abs(unscaled).ToString(CultureInfo.InvariantCulture), scale);

    private static string DecimalText(bool negative, string digits, int scale)
    {
        if (scale > 0)
        {
            if (digits.Length <= scale) digits = new string('0', scale - digits.Length + 1) + digits;
            string whole = digits[..^scale], fraction = digits[^scale..].TrimEnd('0');
            digits = fraction.Length == 0 ? whole : $"{whole}.{fraction}";
        }
        return negative && digits != "0" ? "-" + digits : digits;
    }

    /// <summary>
    /// A bound above <paramref name="value"/>: its longest prefix of at most 1024 bytes ending on a character's end, the
    /// last character of it replaced by the next code point (the one before taken where it is the last code point).
    /// </summary>
    internal static byte[] UpperBound(ReadOnlySpan<byte> value)
    {
        Span<byte> bound = stackalloc byte[MaxStringBytes + 4];
        return bound[..UpperBound(value, bound)].ToArray();
    }

    /// <summary>The bound of <see cref="UpperBound(ReadOnlySpan{byte})"/> written into <paramref name="bound"/> (1028 bytes or more); returns its length.</summary>
    private static int UpperBound(ReadOnlySpan<byte> value, Span<byte> bound)
    {
        ReadOnlySpan<byte> prefix = value[..CharacterEnd(value, MaxStringBytes)];
        while (!prefix.IsEmpty)
        {
            int last = CharacterEnd(prefix, prefix.Length - 1);
            if (System.Text.Rune.DecodeFromUtf8(prefix[last..], out System.Text.Rune rune, out _) == System.Buffers.OperationStatus.Done && rune.Value < 0x10FFFF)
            {
                int next = rune.Value + 1;
                if (next == 0xD800) next = 0xE000; // past the surrogates
                prefix[..last].CopyTo(bound);
                return last + new System.Text.Rune(next).EncodeToUtf8(bound[last..]);
            }
            prefix = prefix[..last];
        }
        // (a prefix of invalid bytes or of U+10FFFF only: every value of that prefix lies below its successor byte string)
        prefix = value[..CharacterEnd(value, MaxStringBytes)];
        prefix.CopyTo(bound);
        bound[prefix.Length] = 0xFF;
        return prefix.Length + 1;
    }

    /// <summary>The largest end at or before <paramref name="limit"/> that does not cut a UTF-8 character.</summary>
    private static int CharacterEnd(ReadOnlySpan<byte> value, int limit)
    {
        if (limit >= value.Length) return value.Length;
        int end = limit;
        // Back over continuation bytes to the start of the character the limit falls in.
        while (end > 0 && (value[end] & 0xC0) == 0x80) end--;
        return end;
    }
}
