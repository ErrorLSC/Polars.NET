using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Ordering;

/// <summary>
/// How <see cref="OrderedPrefix"/> turns values into images. <see cref="Natural"/> follows the natural order of
/// <see cref="ArrowOrder"/>; the other settings reproduce the variations of other systems' encodings (Iceberg's
/// Z-order bytes, for instance).
/// </summary>
public sealed record PrefixOptions
{
    /// <summary>The natural order: nulls 0, -0.0 equal to 0.0, true 1, strings by their first eight bytes, times as stored.</summary>
    public static PrefixOptions Natural { get; } = new();

    /// <summary>The image of a null.</summary>
    public ulong NullImage { get; init; }

    /// <summary>Whether -0.0 takes the image of 0.0 (they compare equal); false keeps it just below 0.0.</summary>
    public bool EqualZeros { get; init; } = true;

    /// <summary>The image of true (false's is 0).</summary>
    public ulong TrueImage { get; init; } = 1;

    /// <summary>
    /// Whether a string's prefix ends before the first UTF-8 character that does not fit whole in eight bytes (the bytes
    /// after it zero), as Java's <c>CharsetEncoder</c> fills a buffer; else the prefix is the first eight bytes. Binary
    /// values always take their first eight bytes.
    /// </summary>
    /// <remarks>
    /// Cut so, images do not always keep the strings' order: "aaaaaaa字" (its 字 left out) images below "aaaaaaab".
    /// </remarks>
    public bool WholeCharacters { get; init; }

    /// <summary>
    /// The unit of the counts timestamps and durations are imaged by: the stored count converted (a coarser unit
    /// rounds down, toward the past); null for the count as stored.
    /// </summary>
    public TimeUnit? Unit { get; init; }
}

/// <summary>
/// Order-preserving 64-bit images of the values of an Arrow column: when a value sorts before another, its image is not
/// above the other's, compared as unsigned numbers (equal values, and values sharing a prefix, share an image). Images
/// feed radix sorts, range partitioning and space-filling curves (<see cref="Curves.SpaceFillingCurve"/>), which then
/// need no knowledge of the column's type.
/// </summary>
/// <remarks>
/// Integers, dates, times, timestamps and durations: the count, its sign bit flipped (unsigned integers as they are).
/// Floating-point numbers: as doubles, the IEEE bits with the sign bit flipped for positives and every bit flipped for
/// negatives; every NaN the same image, above positive infinity. Decimals: the unscaled value as an integer (128-bit ones
/// by their high 64 bits). Booleans: 0 and <see cref="PrefixOptions.TrueImage"/>. Strings and binaries: their first
/// eight bytes, big-endian, zero-padded. Dictionary-encoded values: their values' images.
/// </remarks>
public static partial class OrderedPrefix
{
    private const ulong SignBit = 0x8000_0000_0000_0000UL;

    /// <summary>Whether values of <paramref name="type"/> have images here.</summary>
    public static bool CanImage(IArrowType type) => type switch
    {
        DictionaryType d => CanImage(d.ValueType),
        Int8Type or Int16Type or Int32Type or Int64Type or UInt8Type or UInt16Type or UInt32Type or UInt64Type => true,
        HalfFloatType or FloatType or DoubleType => true,
        Decimal32Type or Decimal64Type or Decimal128Type => true,
        Decimal256Type => false, // a fixed-size binary type to Apache.Arrow: not its bytes
        Date32Type or Date64Type or Time32Type or Time64Type or TimestampType or DurationType => true,
        BooleanType or NullType => true,
        StringType or LargeStringType or StringViewType or BinaryType or LargeBinaryType or BinaryViewType or FixedSizeBinaryType => true,
        _ => false,
    };

    /// <summary>Writes the image of each value of <paramref name="column"/> to <paramref name="images"/>.</summary>
    /// <param name="column">The values.</param>
    /// <param name="images">Receives one image per value: exactly as long as the column.</param>
    /// <param name="options">How values become images; null for <see cref="PrefixOptions.Natural"/>.</param>
    /// <exception cref="ArgumentException">The images are not as long as the column.</exception>
    /// <exception cref="NotSupportedException">The column's values have no images here (<see cref="CanImage"/>).</exception>
    /// <exception cref="OverflowException">A timestamp or duration does not fit a finer <see cref="PrefixOptions.Unit"/>.</exception>
    public static void Write(IArrowArray column, Span<ulong> images, PrefixOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(column);
        if (images.Length != column.Length) throw new ArgumentException($"The images hold {images.Length} slots for {column.Length} values.", nameof(images));
        options ??= PrefixOptions.Natural;
        if (column is DictionaryArray dictionary)
        {
            Dictionary(dictionary, images, options);
            return;
        }
        Values(column, images, options);
        if (column.NullCount == 0) return;
        for (int i = 0; i < images.Length; i++)
        {
            if (column.IsNull(i)) images[i] = options.NullImage;
        }
    }

    // The images of the values (nulls' slots hold whatever their stored values give).
    private static void Values(IArrowArray column, Span<ulong> images, PrefixOptions options)
    {
        switch (column)
        {
            case Int8Array a: Signed(a.Values, images); break;
            case Int16Array a: Signed(a.Values, images); break;
            case Int32Array a: Signed(a.Values, images); break;
            case Int64Array a: Signed(a.Values, images); break;
            case UInt8Array a: Unsigned(a.Values, images); break;
            case UInt16Array a: Unsigned(a.Values, images); break;
            case UInt32Array a: Unsigned(a.Values, images); break;
            case UInt64Array a: a.Values.CopyTo(images); break;
            case HalfFloatArray a:
                for (int i = 0; i < images.Length; i++) images[i] = Double((double)a.Values[i], options.EqualZeros);
                break;
            case FloatArray a:
                for (int i = 0; i < images.Length; i++) images[i] = Double(a.Values[i], options.EqualZeros);
                break;
            case DoubleArray a:
                for (int i = 0; i < images.Length; i++) images[i] = Double(a.Values[i], options.EqualZeros);
                break;
            case Date32Array a: Signed(a.Values, images); break;
            case Date64Array a: Signed(a.Values, images); break;
            case Time32Array a: Signed(a.Values, images); break;
            case Time64Array a: Signed(a.Values, images); break;
            case TimestampArray a: Counts(a.Values, ((TimestampType)a.Data.DataType).Unit, options.Unit, images); break;
            case DurationArray a: Counts(a.Values, ((DurationType)a.Data.DataType).Unit, options.Unit, images); break;
            case BooleanArray a:
                for (int i = 0; i < images.Length; i++) images[i] = a.GetValue(i) == true ? options.TrueImage : 0;
                break;
            case NullArray:
                images.Fill(options.NullImage);
                break;
            case Decimal256Array:
                throw new NotSupportedException($"Values of type {column.Data.DataType.Name} have no ordered images.");
            case Decimal32Array or Decimal64Array or Decimal128Array:
                Decimals(column, images);
                break;
            case StringArray or LargeStringArray or StringViewArray:
                Bytes(column, images, options.WholeCharacters);
                break;
            case BinaryArray or LargeBinaryArray or BinaryViewArray or Apache.Arrow.Arrays.FixedSizeBinaryArray:
                Bytes(column, images, wholeCharacters: false);
                break;
            default:
                throw new NotSupportedException($"Values of type {column.Data.DataType.Name} have no ordered images.");
        }
    }

    private static void Signed<T>(ReadOnlySpan<T> values, Span<ulong> images) where T : struct, System.Numerics.IBinaryInteger<T>
    {
        for (int i = 0; i < images.Length; i++) images[i] = (ulong)long.CreateTruncating(values[i]) ^ SignBit;
    }

    private static void Unsigned<T>(ReadOnlySpan<T> values, Span<ulong> images) where T : struct, System.Numerics.IBinaryInteger<T>
    {
        for (int i = 0; i < images.Length; i++) images[i] = ulong.CreateTruncating(values[i]);
    }

    /// <summary>The image of a double: NaN one value above every number; -0.0 that of 0.0 when <paramref name="equalZeros"/>.</summary>
    internal static ulong Double(double value, bool equalZeros)
    {
        if (double.IsNaN(value)) return NaNImage; // one NaN, whatever its sign and payload
        if (equalZeros && value == 0) value = 0;
        long bits = BitConverter.DoubleToInt64Bits(value);
        return (ulong)(bits ^ ((bits >> 63) | long.MinValue));
    }

    // The image of the quiet NaN 0x7FF8_0000_0000_0000 (a positive value: its sign bit flipped).
    private const ulong NaNImage = 0xFFF8_0000_0000_0000UL;

    // Counts in the unit asked (a coarser one rounding down).
    private static void Counts(ReadOnlySpan<long> values, TimeUnit stored, TimeUnit? wanted, Span<ulong> images)
    {
        if (wanted is not { } unit || unit == stored)
        {
            Signed(values, images);
            return;
        }
        long from = ArrowTypes.UnitsPerSecond(stored), to = ArrowTypes.UnitsPerSecond(unit);
        if (from > to)
        {
            long divisor = from / to;
            for (int i = 0; i < images.Length; i++) images[i] = (ulong)FloorDiv(values[i], divisor) ^ SignBit;
        }
        else
        {
            long factor = to / from;
            for (int i = 0; i < images.Length; i++) images[i] = (ulong)checked(values[i] * factor) ^ SignBit;
        }

        static long FloorDiv(long value, long divisor)
        {
            (long q, long r) = Math.DivRem(value, divisor);
            return r < 0 ? q - 1 : q;
        }
    }

    private static void Decimals(IArrowArray column, Span<ulong> images)
    {
        ArrayData data = column.Data;
        int width = ((FixedWidthType)data.DataType).BitWidth / 8;
        ReadOnlySpan<byte> values = data.Buffers[1].Span.Slice(data.Offset * width, images.Length * width);
        for (int i = 0; i < images.Length; i++)
        {
            ReadOnlySpan<byte> v = values.Slice(i * width, width);
            images[i] = width switch
            {
                4 => (ulong)(long)BinaryPrimitives.ReadInt32LittleEndian(v) ^ SignBit,
                8 => (ulong)BinaryPrimitives.ReadInt64LittleEndian(v) ^ SignBit,
                _ => (ulong)(BinaryPrimitives.ReadInt128LittleEndian(v) >> 64) ^ SignBit,
            };
        }
    }

    private static void Bytes(IArrowArray column, Span<ulong> images, bool wholeCharacters)
    {
        for (int i = 0; i < images.Length; i++)
        {
            ReadOnlySpan<byte> value = column.IsNull(i) ? [] : ArrowBytes.Of(column, i);
            // A character that straddles the eighth byte is left out whole: the bytes after the prefix's end continue it.
            images[i] = OfBytes(wholeCharacters ? value[..Text.Utf8Text.CharacterEnd(value, 8)] : value);
        }
    }

    /// <summary>The image of a string: its first eight bytes, the first one the uppermost, zeros behind a shorter one's.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong OfBytes(ReadOnlySpan<byte> value)
    {
        int length = value.Length;
        ref byte first = ref MemoryMarshal.GetReference(value);
        if (length >= 8) return BigEndian(Unsafe.ReadUnaligned<ulong>(ref first));
        // Two reads that may overlap, or the three bytes there may be.
        if (length >= 4) return (ulong)BigEndian(Unsafe.ReadUnaligned<uint>(ref first)) << 32 | (ulong)BigEndian(Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref first, length - 4))) << 8 * (8 - length);
        if (length == 0) return 0;
        int middle = length >> 1, last = length - 1;
        return (ulong)first << 56 | (ulong)Unsafe.Add(ref first, middle) << 56 - 8 * middle | (ulong)Unsafe.Add(ref first, last) << 56 - 8 * last;
    }

    private static ulong BigEndian(ulong word) => BitConverter.IsLittleEndian ? BinaryPrimitives.ReverseEndianness(word) : word;

    private static uint BigEndian(uint word) => BitConverter.IsLittleEndian ? BinaryPrimitives.ReverseEndianness(word) : word;

    private static void Dictionary(DictionaryArray column, Span<ulong> images, PrefixOptions options)
    {
        IArrowArray values = column.Dictionary;
        using var dictionaryImages = new NativeArray<ulong>(values.Length);
        Write(values, dictionaryImages.AsSpan(0, values.Length), options);
        ReadOnlySpan<ulong> byValue = dictionaryImages.AsSpan(0, values.Length);
        IArrowArray indices = column.Indices;
        for (int i = 0; i < images.Length; i++)
        {
            images[i] = indices.IsNull(i) ? options.NullImage : byValue[ArrowDictionaries.Index(indices, i)];
        }
    }
}
