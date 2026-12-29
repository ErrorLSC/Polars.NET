using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

// Values as text and text as values: what a cast to and from strings does (SEMANTICS.md, Casts).
internal static unsafe partial class TextBlocks
{
    /// <summary>Whether <see cref="Shown"/> writes values of <paramref name="type"/>: booleans, numbers, dates, times of day, times without a zone or with one that is known, and UUIDs.</summary>
    public static bool Shows(IArrowType type) =>
        type is BooleanType or IntegerType or HalfFloatType or FloatType or DoubleType or Decimal128Type { Scale: >= 0 } or Date32Type or TimeType or TimestampType { Timezone: null or "" }
        || type is TimestampType { Timezone: { } zone } && TimeZoneOffsets.For(zone) is not null || ArrowTypes.IsUuid(type);

    /// <summary>Whether <see cref="Read"/> reads values of <paramref name="type"/>: booleans, numbers but half floats, dates, times of day, times without a zone or with one that is known, and UUIDs.</summary>
    public static bool Reads(IArrowType type) => type is not HalfFloatType && Shows(type);

    /// <summary>
    /// Each value of <paramref name="type"/> as text: <c>true</c> and <c>false</c>; an integer as its digits behind a <c>-</c>; a decimal with
    /// all the places of its scale; a floating number as its shortest digits that read back as it (<see cref="FloatText.Shortest{T}"/>;
    /// <c>NaN</c>, <c>inf</c>, <c>-inf</c>); a date as <c>yyyy-MM-dd</c>; a time as its date, a space and <c>HH:mm:ss</c>, then the
    /// fraction of the second without zeros at its end, where it has one; a time of day as such a time without its date; an instant as its time in the zone of its type and the offset there (<c>+00</c>, <c>-05</c>, <c>+05:30</c>); a UUID as 32 hexadecimal digits in lower case, 8-4-4-4-12. With <paramref name="room"/> long ones lie there, else in the scratch.
    /// </summary>
    public static ColumnBlock Shown(in ColumnBlock values, IArrowType type, BlockScratch scratch, TextRoom? room = null) => type switch
    {
        BooleanType => Truths(values, scratch),
        Int8Type => EachShown<sbyte, Whole<sbyte>>(values, default, scratch, room),
        UInt8Type => EachShown<byte, Whole<byte>>(values, default, scratch, room),
        Int16Type => EachShown<short, Whole<short>>(values, default, scratch, room),
        UInt16Type => EachShown<ushort, Whole<ushort>>(values, default, scratch, room),
        Int32Type => EachShown<int, Whole<int>>(values, default, scratch, room),
        UInt32Type => EachShown<uint, Whole<uint>>(values, default, scratch, room),
        Int64Type => EachShown<long, Whole<long>>(values, default, scratch, room),
        UInt64Type => EachShown<ulong, Whole<ulong>>(values, default, scratch, room),
        HalfFloatType => EachShown<Half, Floating<Half>>(values, default, scratch, room),
        FloatType => EachShown<float, Floating<float>>(values, default, scratch, room),
        DoubleType => EachShown<double, Floating<double>>(values, default, scratch, room),
        Decimal128Type { Scale: >= 0 } decimals => EachShown<Int128, Places>(values, new(decimals.Scale), scratch, room),
        Date32Type => EachShown<int, Day>(values, default, scratch, room),
        Time32Type time => EachShown<int, Clock<int>>(values, new(ArrowTypes.UnitsPerSecond(time.Unit)), scratch, room),
        Time64Type time => EachShown<long, Clock<long>>(values, new(ArrowTypes.UnitsPerSecond(time.Unit)), scratch, room),
        TimestampType { Timezone: null or "" } time => EachShown<long, Moment>(values, new(ArrowTypes.UnitsPerSecond(time.Unit)), scratch, room),
        TimestampType { Timezone: { } zone } time when TimeZoneOffsets.For(zone) is { } offsets => EachShown<long, Instant>(values, new(offsets, ArrowTypes.UnitsPerSecond(time.Unit)), scratch, room),
        _ when ArrowTypes.IsUuid(type) => UuidsShown(values, 'D', scratch, room),
        _ => throw new ArgumentException($"{type.Name} values are not written as text."),
    };

    /// <summary>Times in <paramref name="unit"/> since 1970-01-01, written by <paramref name="format"/> (compiled for times without a zone).</summary>
    public static ColumnBlock TimesShown(in ColumnBlock times, TimeUnit unit, TemporalFormat format, BlockScratch scratch, TextRoom? room = null) =>
        EachShown<long, Formatted>(times, new(format, ArrowTypes.UnitsPerSecond(unit)), scratch, room);

    private readonly struct Formatted(TemporalFormat format, long perSecond) : IShow<long>
    {
        public int Most => format.MaxBytes;

        public int Write(long value, Span<byte> to)
        {
            long seconds = IsoTemporal.FloorSeconds(value, perSecond, out long rest), days = IsoTemporal.FloorDays(seconds, out int second);
            return format.Format(new() { Days = days, SecondOfDay = second, Nanosecond = (int)(rest * (1_000_000_000 / perSecond)), UnixSeconds = seconds }, to);
        }
    }

    /// <summary>The time each string says by <paramref name="reader"/>, in microseconds since 1970-01-01: null where it says none.</summary>
    public static ColumnBlock TimesOf(in ColumnBlock texts, TimeReader reader, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        long* times = scratch.RentPointer<long>(flat.Length); // every row is written
        ulong* valid = scratch.RentPointer<ulong>(Masks.Words(flat.Length));
        new Span<ulong>(valid, Masks.Words(flat.Length)).Clear(); // set by OR
        for (int row = 0; row < flat.Length; row++)
        {
            times[row] = 0;
            if (IsValid(flat, row) && reader.TryRead(flat.Bytes(row), out times[row])) valid[row >> 6] |= 1UL << (row & 63);
        }
        return ColumnBlock.Flat(StorageType.Int64, times, valid, flat.Length);
    }

    /// <summary>The text of a value.</summary>
    private interface IShow<T> where T : unmanaged
    {
        /// <summary>The most bytes a value takes.</summary>
        int Most { get; }

        /// <summary>Writes <paramref name="value"/> to the start of <paramref name="to"/> (<see cref="Most"/> bytes at least): the bytes written.</summary>
        int Write(T value, Span<byte> to);
    }

    private readonly struct Whole<T> : IShow<T> where T : unmanaged, IBinaryInteger<T>
    {
        public int Most => 20;

        public int Write(T value, Span<byte> to)
        {
            value.TryFormat(to, out int written, default, CultureInfo.InvariantCulture);
            return written;
        }
    }

    private readonly struct Floating<T> : IShow<T> where T : unmanaged, IFloatingPointIeee754<T>, IUtf8SpanFormattable
    {
        public int Most => FloatText.MaxShortestBytes;

        public int Write(T value, Span<byte> to)
        {
            if (T.IsFinite(value)) return FloatText.Shortest(value, to);
            ReadOnlySpan<byte> named = T.IsNaN(value) ? "NaN"u8 : T.IsNegative(value) ? "-inf"u8 : "inf"u8;
            named.CopyTo(to);
            return named.Length;
        }
    }

    private readonly struct Places(int scale) : IShow<Int128>
    {
        public int Most => DecimalText.MaxFormatBytes;

        public int Write(Int128 value, Span<byte> to) => DecimalText.Format(value, scale, strip: false, to);
    }

    private readonly struct Day : IShow<int>
    {
        public int Most => 16;

        public int Write(int value, Span<byte> to) => IsoTemporal.FormatDate(value, to);
    }

    private readonly struct Moment(long perSecond) : IShow<long>
    {
        // A year of a count of seconds has up to 12 digits.
        public int Most => 48;

        public int Write(long value, Span<byte> to)
        {
            long seconds = IsoTemporal.FloorSeconds(value, perSecond, out long rest);
            int at = IsoTemporal.FormatDate(IsoTemporal.FloorDays(seconds, out int ofDay), to);
            to[at++] = (byte)' ';
            return at + WriteClock(ofDay, (int)(rest * (1_000_000_000 / perSecond)), to[at..]);
        }
    }

    private readonly struct Instant(TimeZoneOffsets zone, long perSecond) : IShow<long>
    {
        public int Most => 48;

        public int Write(long value, Span<byte> to)
        {
            long seconds = IsoTemporal.FloorSeconds(value, perSecond, out long rest);
            int offset = zone.OffsetAt(seconds);
            int at = IsoTemporal.FormatDate(IsoTemporal.FloorDays(seconds + offset, out int ofDay), to);
            to[at++] = (byte)' ';
            at += WriteClock(ofDay, (int)(rest * (1_000_000_000 / perSecond)), to[at..]);
            to[at++] = offset < 0 ? (byte)'-' : (byte)'+';
            offset = Math.Abs(offset);
            at += IsoTemporal.FormatDigits(offset / 3600, 2, to[at..]);
            // (Minutes, and the seconds of the offsets of long ago, where there are any.)
            if (offset % 3600 is > 0 and var rests)
            {
                to[at++] = (byte)':';
                at += IsoTemporal.FormatDigits(rests / 60, 2, to[at..]);
                if (rests % 60 > 0)
                {
                    to[at++] = (byte)':';
                    at += IsoTemporal.FormatDigits(rests % 60, 2, to[at..]);
                }
            }
            return at;
        }
    }

    private readonly struct Clock<T>(long perSecond) : IShow<T> where T : unmanaged, IBinaryInteger<T>
    {
        public int Most => 18;

        public int Write(T value, Span<byte> to)
        {
            (long seconds, long rest) = Math.DivRem(long.CreateTruncating(value), perSecond);
            return WriteClock((int)seconds, (int)(rest * (1_000_000_000 / perSecond)), to);
        }
    }

    // A second of the day as HH:mm:ss, and the fraction behind it without zeros at its end, where it has one: the bytes written.
    private static int WriteClock(int ofDay, int nanos, Span<byte> to)
    {
        int at = IsoTemporal.FormatClock(ofDay, to);
        if (nanos == 0) return at;
        to[at++] = (byte)'.';
        IsoTemporal.FormatDigits(nanos, 9, to[at..]);
        int digits = 9;
        while (to[at + digits - 1] == (byte)'0') digits--;
        return at + digits;
    }

    /// <summary>Each value shown: a constant once, the entries of a dictionary with fewer entries than rows once each.</summary>
    private static ColumnBlock EachShown<T, TShow>(in ColumnBlock values, TShow show, BlockScratch scratch, TextRoom? room)
        where T : unmanaged
        where TShow : struct, IShow<T>
    {
        ColumnBlock given = values;
        if (values.Encoding == BlockEncoding.Constant)
        {
            given.Length = 1;
            return Constant(ShownOf<T, TShow>(given, show, scratch, null), values.Length);
        }
        if (values.Encoding != BlockEncoding.Dictionary || values.Entries->Length > values.Length) return ShownOf<T, TShow>(given, show, scratch, room);
        given.Entries = scratch.RentPointer<ColumnBlock>(1);
        *given.Entries = ShownOf<T, TShow>(*values.Entries, show, scratch, room);
        given.Storage = StorageType.Views;
        return BlockKernels.Flatten(given, StorageType.Views, scratch);
    }

    private static ColumnBlock ShownOf<T, TShow>(in ColumnBlock values, TShow show, BlockScratch scratch, TextRoom? shared)
        where T : unmanaged
        where TShow : struct, IShow<T>
    {
        ColumnBlock flat = BlockKernels.Flatten(values, StorageTypes.Of<T>(), scratch);
        int valid = flat.Valid == null ? flat.Length : Masks.Count(flat.ValidWords);
        ColumnBlock result = Written(flat.Length, (long)valid * show.Most, scratch, shared, out int used);
        result.Valid = flat.Valid;
        int room = (int)result.Buffers->Length;
        byte* bytes = result.Buffers->Pointer;
        UInt128* target = (UInt128*)result.Values;
        T* source = (T*)flat.Values;
        for (int row = 0; row < flat.Length; row++)
        {
            target[row] = default;
            if (!IsValid(flat, row)) continue;
            Span<byte> to = new(bytes + used, room - used);
            int written = show.Write(source[row], to);
            if (written > BytesTests.MaxInline)
            {
                SetLong((int*)(target + row), bytes, ref used, written);
                continue;
            }
            to[..written].CopyTo(new((byte*)(target + row) + 4, written));
            *(int*)(target + row) = written;
        }
        if (shared is not null) *result.Buffers = shared.End(used);
        return result;
    }

    // true and false, in the views themselves.
    private static ColumnBlock Truths(in ColumnBlock values, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(values, StorageType.Bit, scratch);
        UInt128* target = scratch.RentPointer<UInt128>(flat.Length); // every row is written
        ulong* bits = (ulong*)flat.Values;
        for (int row = 0; row < flat.Length; row++)
        {
            target[row] = default;
            if (!IsValid(flat, row)) continue;
            ReadOnlySpan<byte> named = (bits[row >> 6] >> (row & 63) & 1) != 0 ? "true"u8 : "false"u8;
            named.CopyTo(new((byte*)(target + row) + 4, named.Length));
            *(int*)(target + row) = named.Length;
        }
        return ColumnBlock.Flat(StorageType.Views, target, flat.Valid, flat.Length);
    }

    /// <summary>
    /// Each string as a value of <paramref name="type"/>, read whole (no space around it) and exactly, never rounded: an integer and a
    /// decimal are a number in digits with an optional sign, point and exponent (<c>12</c>, <c>-1.50</c>, <c>1e3</c>) whose value the type
    /// holds: no places for an integer (<c>1.0</c> is one, <c>1.5</c> is none), no more than its scale and its precision for a decimal;
    /// a floating number as <see cref="FastDouble"/> reads it, to the nearest value (<c>inf</c>, <c>infinity</c>,
    /// <c>nan</c> in any case); a boolean <c>true</c> / <c>false</c>, <c>t</c> / <c>f</c>, <c>yes</c> / <c>no</c>, <c>y</c> / <c>n</c>, <c>1</c> / <c>0</c> in any case; a time
    /// <c>yyyy-MM-dd</c> alone, or with <c>T</c> or a space and <c>HH:mm[:ss[.f]]</c> (seven digits of a fraction at most, those finer than
    /// the unit dropped) and no offset; a date the date of such a time; a time of day <c>HH:mm[:ss[.f]]</c>, its fraction as that one's; an instant as <see cref="IsoTemporal.TryReadInstant"/> has it, in the zone of its type; a UUID 32 hexadecimal digits in any case, 8-4-4-4-12 or without a hyphen, in braces or none. In <paramref name="failed"/> the rows whose string is not null and
    /// is no such value (they hold a zero), or null when there is none.
    /// </summary>
    public static ColumnBlock Read(in ColumnBlock texts, IArrowType type, BlockScratch scratch, out ulong* failed) => type switch
    {
        BooleanType => ReadTruths(texts, scratch, out failed),
        Int8Type => ReadOf<sbyte, WholeRead<sbyte>>(texts, default, scratch, out failed),
        UInt8Type => ReadOf<byte, WholeRead<byte>>(texts, default, scratch, out failed),
        Int16Type => ReadOf<short, WholeRead<short>>(texts, default, scratch, out failed),
        UInt16Type => ReadOf<ushort, WholeRead<ushort>>(texts, default, scratch, out failed),
        Int32Type => ReadOf<int, WholeRead<int>>(texts, default, scratch, out failed),
        UInt32Type => ReadOf<uint, WholeRead<uint>>(texts, default, scratch, out failed),
        Int64Type => ReadOf<long, WholeRead<long>>(texts, default, scratch, out failed),
        UInt64Type => ReadOf<ulong, WholeRead<ulong>>(texts, default, scratch, out failed),
        FloatType => ReadOf<float, SingleRead>(texts, default, scratch, out failed),
        DoubleType => ReadOf<double, DoubleRead>(texts, default, scratch, out failed),
        Decimal128Type { Scale: >= 0 } decimals => ReadOf<Int128, PlacesRead>(texts, new(decimals.Precision, decimals.Scale), scratch, out failed),
        Date32Type => ReadOf<int, DayRead>(texts, default, scratch, out failed),
        Time32Type time => ReadOf<int, ClockRead<int>>(texts, new(1_000_000_000 / ArrowTypes.UnitsPerSecond(time.Unit)), scratch, out failed),
        Time64Type time => ReadOf<long, ClockRead<long>>(texts, new(1_000_000_000 / ArrowTypes.UnitsPerSecond(time.Unit)), scratch, out failed),
        TimestampType { Timezone: null or "" } time => ReadOf<long, MomentRead>(texts, new(1_000_000_000 / ArrowTypes.UnitsPerSecond(time.Unit)), scratch, out failed),
        TimestampType { Timezone: { } zone } time when TimeZoneOffsets.For(zone) is { } offsets =>
            ReadOf<long, InstantRead>(texts, new(offsets, 1_000_000_000 / ArrowTypes.UnitsPerSecond(time.Unit)), scratch, out failed),
        _ when ArrowTypes.IsUuid(type) => ReadUuids(texts, scratch, out failed),
        _ => throw new ArgumentException($"{type.Name} values are not read from text."),
    };

    /// <summary>
    /// The strings of <paramref name="texts"/> as whole numbers of <paramref name="type"/> written in digits alone, behind a sign or none (no point, no
    /// exponent, no space): <paramref name="failed"/> has the rows of those that are none, or beyond the type.
    /// </summary>
    public static ColumnBlock ReadDigits(in ColumnBlock texts, IntegerType type, BlockScratch scratch, out ulong* failed) => type switch
    {
        Int8Type => ReadOf<sbyte, DigitsRead<sbyte>>(texts, default, scratch, out failed),
        UInt8Type => ReadOf<byte, DigitsRead<byte>>(texts, default, scratch, out failed),
        Int16Type => ReadOf<short, DigitsRead<short>>(texts, default, scratch, out failed),
        UInt16Type => ReadOf<ushort, DigitsRead<ushort>>(texts, default, scratch, out failed),
        Int32Type => ReadOf<int, DigitsRead<int>>(texts, default, scratch, out failed),
        UInt32Type => ReadOf<uint, DigitsRead<uint>>(texts, default, scratch, out failed),
        Int64Type => ReadOf<long, DigitsRead<long>>(texts, default, scratch, out failed),
        _ => ReadOf<ulong, DigitsRead<ulong>>(texts, default, scratch, out failed),
    };

    /// <summary>A value read from text.</summary>
    private interface IRead<T> where T : unmanaged
    {
        bool TryRead(ReadOnlySpan<byte> text, out T value);
    }

    /// <summary>Whether <paramref name="text"/> is digits behind an optional sign.</summary>
    private static bool IsDigits(ReadOnlySpan<byte> text)
    {
        if (text.Length > 0 && text[0] is (byte)'+' or (byte)'-') text = text[1..];
        return text.Length > 0 && !text.ContainsAnyExceptInRange((byte)'0', (byte)'9');
    }

    /// <summary>Whether <paramref name="text"/> is a number whose value is whole (<c>12</c>, <c>1e3</c>, <c>1.0</c>), whatever the range of a type.</summary>
    public static bool IsWhole(ReadOnlySpan<byte> text) => IsDigits(text) || DecimalText.TryParse(text, 38, 0, out _);

    private readonly struct DigitsRead<T> : IRead<T> where T : unmanaged, IBinaryInteger<T>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out T value)
        {
            value = default;
            return IsDigits(text) && T.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out value);
        }
    }

    private readonly struct WholeRead<T> : IRead<T> where T : unmanaged, IBinaryInteger<T>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out T value)
        {
            // Digits alone, as most are written: the parser of .NET, which takes more signs than these two.
            if (IsDigits(text)) return T.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out value);
            // A point or an exponent: the exact value, where it has no places and the type holds it.
            value = default;
            if (!DecimalText.TryParse(text, 38, 0, out Int128 wide)) return false;
            value = T.CreateTruncating(wide);
            return Int128.CreateTruncating(value) == wide && T.IsNegative(value) == Int128.IsNegative(wide);
        }
    }

    private readonly struct SingleRead : IRead<float>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out float value) => FastDouble.TryParse(text, out value);
    }

    private readonly struct DoubleRead : IRead<double>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out double value) => FastDouble.TryParse(text, out value);
    }

    private readonly struct PlacesRead(int precision, int scale) : IRead<Int128>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out Int128 value) => DecimalText.TryParse(text, precision, scale, out value);
    }

    private readonly struct ClockRead<T>(long nanosPerUnit) : IRead<T> where T : unmanaged, IBinaryInteger<T>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out T value)
        {
            bool isTime = IsoTemporal.TryReadClock(text, out long nanos);
            value = isTime ? T.CreateTruncating(nanos / nanosPerUnit) : T.Zero;
            return isTime;
        }
    }

    private readonly struct DayRead : IRead<int>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out int value)
        {
            value = 0;
            if (!IsoTemporal.TryReadMoment(text, out Int128 nanos)) return false;
            // The day a time lies in, also before 1970.
            Int128 days = (nanos - (nanos < 0 ? NanosPerDay - 1 : 0)) / NanosPerDay;
            value = (int)days;
            return days == value;
        }
    }

    private readonly struct MomentRead(long nanosPerUnit) : IRead<long>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out long value)
        {
            value = 0;
            if (!IsoTemporal.TryReadMoment(text, out Int128 nanos)) return false;
            // The count at or before the time, also before 1970.
            Int128 count = (nanos - (nanos < 0 ? nanosPerUnit - 1 : 0)) / nanosPerUnit;
            value = (long)count;
            return count == value;
        }
    }

    private readonly struct InstantRead(TimeZoneOffsets zone, long nanosPerUnit) : IRead<long>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out long value)
        {
            value = 0;
            if (!IsoTemporal.TryReadInstant(text, zone, out Int128 nanos)) return false;
            Int128 count = (nanos - (nanos < 0 ? nanosPerUnit - 1 : 0)) / nanosPerUnit;
            value = (long)count;
            return count == value;
        }
    }

    private const long NanosPerDay = 86_400 * 1_000_000_000L;

    private static ColumnBlock ReadOf<T, TRead>(in ColumnBlock texts, TRead read, BlockScratch scratch, out ulong* failed)
        where T : unmanaged
        where TRead : struct, IRead<T>
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        T* target = scratch.RentPointer<T>(flat.Length); // every row is written
        failed = null;
        for (int row = 0; row < flat.Length; row++)
        {
            target[row] = default;
            if (IsValid(flat, row) && !read.TryRead(flat.Bytes(row), out target[row])) Fail(ref failed, row, flat.Length, scratch);
        }
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, flat.Valid, flat.Length);
    }

    /// <summary>Whether <paramref name="text"/> names a truth (<c>true</c>, <c>t</c>, <c>yes</c>, <c>y</c>, <c>1</c>) or its opposite (<c>false</c>, <c>f</c>, <c>no</c>, <c>n</c>, <c>0</c>), in any case.</summary>
    public static bool TryReadTruth(ReadOnlySpan<byte> text, out bool value)
    {
        value = text is [(byte)'1'] || Named(text, "t"u8) || Named(text, "true"u8) || Named(text, "y"u8) || Named(text, "yes"u8);
        return value || text is [(byte)'0'] || Named(text, "f"u8) || Named(text, "false"u8) || Named(text, "n"u8) || Named(text, "no"u8);

        static bool Named(ReadOnlySpan<byte> text, ReadOnlySpan<byte> name) => System.Text.Ascii.EqualsIgnoreCase(text, name);
    }

    private static ColumnBlock ReadTruths(in ColumnBlock texts, BlockScratch scratch, out ulong* failed)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        ulong* bits = scratch.RentPointer<ulong>(Masks.Words(flat.Length));
        new Span<ulong>(bits, Masks.Words(flat.Length)).Clear(); // built by OR
        failed = null;
        for (int row = 0; row < flat.Length; row++)
        {
            if (!IsValid(flat, row)) continue;
            if (!TryReadTruth(flat.Bytes(row), out bool value)) Fail(ref failed, row, flat.Length, scratch);
            else if (value) bits[row >> 6] |= 1UL << (row & 63);
        }
        return ColumnBlock.Flat(StorageType.Bit, bits, flat.Valid, flat.Length);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void Fail(ref ulong* failed, int row, int length, BlockScratch scratch)
    {
        if (failed == null)
        {
            failed = scratch.RentPointer<ulong>(Masks.Words(length));
            new Span<ulong>(failed, Masks.Words(length)).Clear(); // built by OR
        }
        failed[row >> 6] |= 1UL << (row & 63);
    }
}
