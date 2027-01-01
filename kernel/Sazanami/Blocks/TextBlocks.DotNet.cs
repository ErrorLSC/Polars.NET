using System.Buffers;
using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Unicode;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

// Values as .NET's own methods write and read them, without a string for each.
internal static unsafe partial class TextBlocks
{
    /// <summary>Numbers of <paramref name="type"/> (see <see cref="Formats"/>) as .NET's <c>ToString(format, symbols)</c> writes them: null where a decimal is beyond what System.Decimal holds.</summary>
    public static ColumnBlock NumbersWritten(in ColumnBlock values, IArrowType type, DotNetNumberFormat format, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => type switch
    {
        Int8Type => Formed<sbyte, NetForm<sbyte>>(values, new(format), scratch, memo, wanted),
        UInt8Type => Formed<byte, NetForm<byte>>(values, new(format), scratch, memo, wanted),
        Int16Type => Formed<short, NetForm<short>>(values, new(format), scratch, memo, wanted),
        UInt16Type => Formed<ushort, NetForm<ushort>>(values, new(format), scratch, memo, wanted),
        Int32Type => Formed<int, NetForm<int>>(values, new(format), scratch, memo, wanted),
        UInt32Type => Formed<uint, NetForm<uint>>(values, new(format), scratch, memo, wanted),
        Int64Type => Formed<long, NetForm<long>>(values, new(format), scratch, memo, wanted),
        UInt64Type => Formed<ulong, NetForm<ulong>>(values, new(format), scratch, memo, wanted),
        FloatType => Formed<float, NetFloatingForm<float>>(values, new(format), scratch, memo, wanted),
        DoubleType => Formed<double, NetFloatingForm<double>>(values, new(format), scratch, memo, wanted),
        Decimal128Type { Scale: >= 0 } decimals => Formed<Int128, NetDecimalForm>(values, new(format, decimals.Scale), scratch, memo, wanted),
        _ => throw new ArgumentException($"{type.Name} values are not written by a format of numbers."),
    };

    private readonly struct NetForm<T>(DotNetNumberFormat format) : IMaker where T : unmanaged, IBinaryInteger<T>
    {
        public long Most(in ColumnBlock flat, ulong* rows) => Rows(flat, rows) * format.Most(20);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryShort(in ColumnBlock flat, int row, UInt128* view) => false;

        public int Write(in ColumnBlock flat, int row, Span<byte> to) => format.Write(((T*)flat.Values)[row], to);
    }

    private readonly struct NetFloatingForm<T>(DotNetNumberFormat format) : IMaker where T : unmanaged, IFloatingPointIeee754<T>
    {
        public long Most(in ColumnBlock flat, ulong* rows) => Rows(flat, rows) * format.Most(format.WritesAllDigits ? WholeDigits<T>(flat, rows) : 20);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryShort(in ColumnBlock flat, int row, UInt128* view) => false;

        public int Write(in ColumnBlock flat, int row, Span<byte> to) => format.Write(((T*)flat.Values)[row], to);
    }

    private readonly struct NetDecimalForm(DotNetNumberFormat format, int scale) : IMaker
    {
        public static bool MayLack => true;

        public long Most(in ColumnBlock flat, ulong* rows) => Rows(flat, rows) * format.Most(30);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryShort(in ColumnBlock flat, int row, UInt128* view) => false;

        public int Write(in ColumnBlock flat, int row, Span<byte> to) => DecimalScaling.TryUnscale(((Int128*)flat.Values)[row], scale, out decimal value) ? format.Write(value, to) : -1;
    }

    /// <summary>
    /// The number of <paramref name="type"/> (an integer, a floating number or a decimal) .NET's <c>Parse(text, styles, symbols)</c> reads of each string: null where it
    /// throws, and where a decimal has more digits or places than the type.
    /// </summary>
    public static ColumnBlock NumbersParsed(in ColumnBlock texts, IArrowType type, NumberStyles styles, NumberFormatInfo symbols, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => type switch
    {
        Int8Type => Parsed<sbyte, NumberParser<sbyte>>(texts, new(styles, symbols), scratch, memo, wanted),
        UInt8Type => Parsed<byte, NumberParser<byte>>(texts, new(styles, symbols), scratch, memo, wanted),
        Int16Type => Parsed<short, NumberParser<short>>(texts, new(styles, symbols), scratch, memo, wanted),
        UInt16Type => Parsed<ushort, NumberParser<ushort>>(texts, new(styles, symbols), scratch, memo, wanted),
        Int32Type => Parsed<int, NumberParser<int>>(texts, new(styles, symbols), scratch, memo, wanted),
        UInt32Type => Parsed<uint, NumberParser<uint>>(texts, new(styles, symbols), scratch, memo, wanted),
        Int64Type => Parsed<long, NumberParser<long>>(texts, new(styles, symbols), scratch, memo, wanted),
        UInt64Type => Parsed<ulong, NumberParser<ulong>>(texts, new(styles, symbols), scratch, memo, wanted),
        FloatType => Parsed<float, NumberParser<float>>(texts, new(styles, symbols), scratch, memo, wanted),
        DoubleType => Parsed<double, NumberParser<double>>(texts, new(styles, symbols), scratch, memo, wanted),
        Decimal128Type { Scale: >= 0 } decimals => Parsed<Int128, DecimalParser>(texts, new(styles, symbols, decimals.Precision, decimals.Scale), scratch, memo, wanted),
        _ => throw new ArgumentException($"{type.Name} values are not parsed as numbers."),
    };

    /// <summary>
    /// The same of decimals, with the strings named that are a number .NET's <c>decimal.Parse</c> reads and <paramref name="type"/> does not hold (<paramref name="failed"/>; null: none): in
    /// the rows of the strings, which are null as well.
    /// </summary>
    public static ColumnBlock DecimalsParsed(in ColumnBlock texts, Decimal128Type type, NumberStyles styles, NumberFormatInfo symbols, BlockScratch scratch, out ulong* failed, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default)
    {
        failed = null;
        ColumnBlock numbers = BlockKernels.Flatten(NumbersParsed(texts, type, styles, symbols, scratch, memo, wanted), StorageType.Int128, scratch);
        if (numbers.Valid == null) return numbers;
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        OfUnits<decimal, AnyDecimal> parser = new(new(styles, symbols));
        for (int w = 0; w < Masks.Words(flat.Length); w++)
        {
            // Texts that gave no number.
            ulong none = ~numbers.Valid[w] & (flat.Valid == null ? ulong.MaxValue : flat.Valid[w]) & (wanted.IsEmpty ? ulong.MaxValue : wanted[w]);
            for (; none != 0; none &= none - 1)
            {
                int row = (w << 6) + BitOperations.TrailingZeroCount(none);
                if (row >= flat.Length) break;
                if (!parser.TryRead(flat.Bytes(row), out _)) continue;
                if (failed == null) failed = Bits(flat.Length, scratch);
                failed[w] |= 1UL << (row & 63);
            }
        }
        return numbers;
    }

    private readonly struct AnyDecimal(NumberStyles styles, NumberFormatInfo symbols) : IParser<decimal>
    {
        public bool TryParse(ReadOnlySpan<char> text, out decimal value) => decimal.TryParse(text, styles, symbols, out value);
    }

    /// <summary>
    /// What .NET reads of each string as a date (Date32), a time of day (Time64 in nanoseconds), a date-time or an instant (a timestamp in microseconds without a zone or in UTC, finer parts dropped): by
    /// <c>ParseExact(text, formats, culture, styles)</c>, or by <c>Parse(text, culture, styles)</c> where there are no formats. Null where it throws.
    /// </summary>
    public static ColumnBlock TimesParsed(in ColumnBlock texts, IArrowType type, string[] formats, DateTimeStyles styles, CultureInfo culture, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => type switch
    {
        Date32Type => Parsed<int, DateParser>(texts, new(formats, styles, culture), scratch, memo, wanted),
        Time64Type { Unit: TimeUnit.Nanosecond } => Parsed<long, ClockParser>(texts, new(formats, styles, culture), scratch, memo, wanted),
        TimestampType { Unit: TimeUnit.Microsecond, Timezone: null or "" } => Parsed<long, MomentParser>(texts, new(formats, styles, culture), scratch, memo, wanted),
        TimestampType { Unit: TimeUnit.Microsecond, Timezone: "UTC" } => Parsed<long, InstantParser>(texts, new(formats, styles, culture), scratch, memo, wanted),
        _ => throw new ArgumentException($"{type.Name} values are not parsed as times."),
    };

    /// <summary>
    /// What .NET reads of each string as a TimeSpan (a duration in microseconds, finer parts dropped): by <c>ParseExact(text, formats, culture, styles)</c>, or by
    /// <c>Parse(text, culture)</c> where there are no formats. Null where it throws.
    /// </summary>
    public static ColumnBlock SpansParsed(in ColumnBlock texts, string[] formats, TimeSpanStyles styles, CultureInfo culture, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        Parsed<long, SpanParser>(texts, new(formats, styles, culture), scratch, memo, wanted);

    /// <summary>The 16 bytes of the Guid .NET reads of each string: by <c>Guid.ParseExact(text, format)</c>, or by <c>Guid.Parse(text)</c> where the format is empty. Null where it throws.</summary>
    public static ColumnBlock GuidsParsed(in ColumnBlock texts, string format, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        Rewritten(texts, new GuidRead(new(new(format))), scratch, memo, wanted);

    /// <summary>
    /// The number of <paramref name="type"/> each string says of an enum with these <paramref name="members"/> (the bits of each one's number), as <c>Enum.Parse(text, ignoreCase)</c>
    /// reads it: a member's name, several behind commas, whose bits are put together, or a number. Null where it throws.
    /// </summary>
    public static ColumnBlock MembersParsed(in ColumnBlock texts, IntegerType type, (string Name, long Value)[] members, bool ignoreCase, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => type switch
    {
        Int8Type => Parsed<sbyte, MemberParser<sbyte>>(texts, new(members, ignoreCase), scratch, memo, wanted),
        UInt8Type => Parsed<byte, MemberParser<byte>>(texts, new(members, ignoreCase), scratch, memo, wanted),
        Int16Type => Parsed<short, MemberParser<short>>(texts, new(members, ignoreCase), scratch, memo, wanted),
        UInt16Type => Parsed<ushort, MemberParser<ushort>>(texts, new(members, ignoreCase), scratch, memo, wanted),
        Int32Type => Parsed<int, MemberParser<int>>(texts, new(members, ignoreCase), scratch, memo, wanted),
        UInt32Type => Parsed<uint, MemberParser<uint>>(texts, new(members, ignoreCase), scratch, memo, wanted),
        Int64Type => Parsed<long, MemberParser<long>>(texts, new(members, ignoreCase), scratch, memo, wanted),
        _ => Parsed<ulong, MemberParser<ulong>>(texts, new(members, ignoreCase), scratch, memo, wanted),
    };

    private static ColumnBlock Parsed<T, TParser>(in ColumnBlock texts, TParser parser, BlockScratch scratch, MapMemo? memo, ReadOnlySpan<ulong> wanted) where T : unmanaged where TParser : struct, IParser<T> =>
        MapKernel.OrNull(texts, StorageType.Views, new EachRead<T, OfUnits<T, TParser>>(new(parser)), scratch, memo, wanted);

    /// <summary>A value .NET reads of a text in UTF-16.</summary>
    private interface IParser<T> where T : unmanaged
    {
        bool TryParse(ReadOnlySpan<char> text, out T value);
    }

    // (Of bytes in UTF-8 .NET does not take a space for the no-break space that parts groups of digits in French or Swedish, and it reads no dates of them.)
    private readonly struct OfUnits<T, TParser>(TParser parser) : IRead<T> where T : unmanaged where TParser : struct, IParser<T>
    {
        private const int OnStack = 256;

        [SkipLocalsInit] // the units are written before they are read
        public bool TryRead(ReadOnlySpan<byte> text, out T value)
        {
            char* memory = null;
            // 512 bytes: a number or a time is seldom longer, and its units are no more than its bytes.
            Span<char> units = text.Length <= OnStack ? stackalloc char[OnStack] : new(memory = (char*)NativeMemoryPool.Alloc(2L * text.Length), text.Length);
            try
            {
                Utf8.ToUtf16(text, units, out _, out int count);
                return parser.TryParse(units[..count], out value);
            }
            finally
            {
                if (memory != null) NativeMemoryPool.Free(memory);
            }
        }
    }

    private readonly struct NumberParser<T>(NumberStyles styles, NumberFormatInfo symbols) : IParser<T> where T : unmanaged, INumberBase<T>
    {
        public bool TryParse(ReadOnlySpan<char> text, out T value) => T.TryParse(text, styles, symbols, out value);
    }

    private readonly struct DecimalParser(NumberStyles styles, NumberFormatInfo symbols, int precision, int scale) : IParser<Int128>
    {
        private readonly UInt128 _limit = DecimalScaling.Limit(precision);

        public bool TryParse(ReadOnlySpan<char> text, out Int128 value)
        {
            value = default;
            return decimal.TryParse(text, styles, symbols, out decimal read) && DecimalScaling.TryScale(read, scale, _limit, out value);
        }
    }

    private readonly struct DateParser(string[] formats, DateTimeStyles styles, CultureInfo culture) : IParser<int>
    {
        public bool TryParse(ReadOnlySpan<char> text, out int value)
        {
            bool isDate = formats.Length == 0 ? DateOnly.TryParse(text, culture, styles, out DateOnly read) : DateOnly.TryParseExact(text, formats, culture, styles, out read);
            value = DateOnlyToDays.Convert(read);
            return isDate;
        }
    }

    private readonly struct ClockParser(string[] formats, DateTimeStyles styles, CultureInfo culture) : IParser<long>
    {
        public bool TryParse(ReadOnlySpan<char> text, out long value)
        {
            bool isTime = formats.Length == 0 ? TimeOnly.TryParse(text, culture, styles, out TimeOnly read) : TimeOnly.TryParseExact(text, formats, culture, styles, out read);
            value = TimeOnlyToNanos.Convert(read);
            return isTime;
        }
    }

    private readonly struct MomentParser(string[] formats, DateTimeStyles styles, CultureInfo culture) : IParser<long>
    {
        public bool TryParse(ReadOnlySpan<char> text, out long value)
        {
            bool isTime = formats.Length == 0 ? DateTime.TryParse(text, culture, styles, out DateTime read) : DateTime.TryParseExact(text, formats, culture, styles, out read);
            value = DateTimeToMicros.Convert(read);
            return isTime;
        }
    }

    private readonly struct InstantParser(string[] formats, DateTimeStyles styles, CultureInfo culture) : IParser<long>
    {
        public bool TryParse(ReadOnlySpan<char> text, out long value)
        {
            bool isTime = formats.Length == 0 ? DateTimeOffset.TryParse(text, culture, styles, out DateTimeOffset read) : DateTimeOffset.TryParseExact(text, formats, culture, styles, out read);
            value = DateTimeOffsetToMicros.Convert(read);
            return isTime;
        }
    }

    private readonly struct SpanParser(string[] formats, TimeSpanStyles styles, CultureInfo culture) : IParser<long>
    {
        public bool TryParse(ReadOnlySpan<char> text, out long value)
        {
            bool isSpan = formats.Length == 0 ? TimeSpan.TryParse(text, culture, out TimeSpan read) : TimeSpan.TryParseExact(text, formats, culture, styles, out read);
            value = TimeSpanToMicros.Convert(read);
            return isSpan;
        }
    }

    private readonly struct GuidParser(string format) : IParser<Guid>
    {
        public bool TryParse(ReadOnlySpan<char> text, out Guid value) => format.Length == 0 ? Guid.TryParse(text, out value) : Guid.TryParseExact(text, format, out value);
    }

    private readonly struct GuidRead(OfUnits<Guid, GuidParser> read) : IRewrite
    {
        public static bool MayLack => true;

        public int Most(ReadOnlySpan<byte> text, int row) => UuidBytes;

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => read.TryRead(text, out Guid value) && value.TryWriteBytes(to) ? UuidBytes : -1;
    }

    private readonly struct MemberParser<T>((string Name, long Value)[] members, bool ignoreCase) : IParser<T> where T : unmanaged, IBinaryInteger<T>
    {
        public bool TryParse(ReadOnlySpan<char> text, out T value)
        {
            if (T.TryParse(text.TrimStart(), NumberStyles.AllowLeadingSign | NumberStyles.AllowTrailingWhite, CultureInfo.InvariantCulture, out value)) return true;
            value = T.Zero;
            while (true)
            {
                int comma = text.IndexOf(',');
                if (!TryFind((comma < 0 ? text : text[..comma]).Trim(), out long bits)) return false;
                value |= T.CreateTruncating(bits);
                if (comma < 0) return true;
                text = text[(comma + 1)..];
            }
        }

        private bool TryFind(ReadOnlySpan<char> name, out long bits)
        {
            foreach (var (known, value) in members)
            {
                if (!name.Equals(known, ignoreCase ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal)) continue;
                bits = value;
                return true;
            }
            bits = 0;
            return false;
        }
    }

    /// <summary>
    /// The integer of <paramref name="type"/> each string says in the digits of its row's base (an Int64), as <see cref="Convert.ToInt32(string, int)"/> and its kin read it: in
    /// base 10 behind a sign or none; in base 2, 8 and 16 (there behind <c>0x</c> or not) the bits of the number, <c>FFFFFFFF</c> -1 of 32. Null where they throw, for another base too.
    /// </summary>
    public static ColumnBlock OfBase(in ColumnBlock texts, in ColumnBlock bases, IntegerType type, BlockScratch scratch) => type switch
    {
        Int8Type => OfBase<sbyte>(texts, bases, scratch),
        UInt8Type => OfBase<byte>(texts, bases, scratch),
        Int16Type => OfBase<short>(texts, bases, scratch),
        UInt16Type => OfBase<ushort>(texts, bases, scratch),
        Int32Type => OfBase<int>(texts, bases, scratch),
        UInt32Type => OfBase<uint>(texts, bases, scratch),
        Int64Type => OfBase<long>(texts, bases, scratch),
        _ => OfBase<ulong>(texts, bases, scratch),
    };

    private static ColumnBlock OfBase<T>(in ColumnBlock texts, in ColumnBlock bases, BlockScratch scratch) where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
    {
        ColumnBlock flat = Flattened(texts, bases.Length, scratch), by = BlockKernels.Flatten(bases, StorageType.Int64, scratch);
        ulong* valid = BlockKernels.ValidInBoth(flat, by, scratch);
        T* target = scratch.RentPointer<T>(flat.Length); // every row is written
        ulong* read = Bits(flat.Length, scratch); // set by OR
        for (int row = 0; row < flat.Length; row++)
        {
            target[row] = default;
            if (IsSet(valid, row) && TryReadBase(flat.Bytes(row), ((long*)by.Values)[row], out target[row])) read[row >> 6] |= 1UL << (row & 63);
        }
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, read, flat.Length);
    }

    private static bool TryReadBase<T>(ReadOnlySpan<byte> text, long numberBase, out T value) where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
    {
        value = default;
        if (numberBase is not (2 or 8 or 10 or 16) || text.IsEmpty) return false;
        bool isNegative = text[0] == '-';
        if (isNegative && (numberBase != 10 || T.MinValue == T.Zero)) return false;
        if (text[0] is (byte)'-' or (byte)'+') text = text[1..];
        if (numberBase == 16 && text is [(byte)'0', (byte)'x' or (byte)'X', ..]) text = text[2..];
        if (text.IsEmpty) return false;
        UInt128 number = 0;
        // What a base of bits says is of the type's width, whatever its sign.
        UInt128 most = numberBase != 10 ? (UInt128.One << (8 * sizeof(T))) - 1 : UInt128.CreateTruncating(T.MaxValue) + (isNegative ? 1u : 0u);
        foreach (byte digit in text)
        {
            int worth = HexText.Value(digit);
            if (worth < 0 || worth >= numberBase) return false;
            number = number * (uint)numberBase + (uint)worth;
            if (number > most) return false;
        }
        value = T.CreateTruncating(isNegative ? (UInt128)(-(Int128)number) : number);
        return true;
    }

    /// <summary>Each string as <see cref="System.Text.RegularExpressions.Regex.Escape"/> has it: a backslash before what a pattern takes for more than itself.</summary>
    public static ColumnBlock Escaped(in ColumnBlock texts, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Rewritten(texts, new PatternEscape(), scratch, memo, wanted);

    private static readonly SearchValues<byte> s_ofPatterns = SearchValues.Create("\t\n\f\r #$()*+.?[\\^{|"u8);

    private readonly struct PatternEscape : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => text.ContainsAny(s_ofPatterns) ? checked(2 * text.Length) : text.Length;

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            int written = 0;
            while (text.IndexOfAny(s_ofPatterns) is >= 0 and var at)
            {
                text[..at].CopyTo(to[written..]);
                written += at;
                to[written++] = (byte)'\\';
                to[written++] = text[at] switch { (byte)'\t' => (byte)'t', (byte)'\n' => (byte)'n', (byte)'\f' => (byte)'f', (byte)'\r' => (byte)'r', var itself => itself };
                text = text[(at + 1)..];
            }
            text.CopyTo(to[written..]);
            return written + text.Length;
        }
    }
}
