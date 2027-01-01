using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

// Values written by a format: a number's notation, places and signs, and a width to fill.
internal static unsafe partial class TextBlocks
{
    /// <summary>Whether <see cref="NumbersFormed(in ColumnBlock, IArrowType, NumberFormat, BlockScratch, MapMemo?, ReadOnlySpan{ulong})"/> writes values of <paramref name="type"/>.</summary>
    public static bool Formats(IArrowType type) => type is IntegerType or FloatType or DoubleType or Decimal128Type { Scale: >= 0 };

    /// <summary>Numbers of <paramref name="type"/> by <paramref name="format"/>.</summary>
    public static ColumnBlock NumbersFormed(in ColumnBlock values, IArrowType type, NumberFormat format, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => type switch
    {
        Int8Type => Formed<sbyte, WholeForm<sbyte>>(values, new(format), scratch, memo, wanted),
        UInt8Type => Formed<byte, WholeForm<byte>>(values, new(format), scratch, memo, wanted),
        Int16Type => Formed<short, WholeForm<short>>(values, new(format), scratch, memo, wanted),
        UInt16Type => Formed<ushort, WholeForm<ushort>>(values, new(format), scratch, memo, wanted),
        Int32Type => Formed<int, WholeForm<int>>(values, new(format), scratch, memo, wanted),
        UInt32Type => Formed<uint, WholeForm<uint>>(values, new(format), scratch, memo, wanted),
        Int64Type => Formed<long, WholeForm<long>>(values, new(format), scratch, memo, wanted),
        UInt64Type => Formed<ulong, WholeForm<ulong>>(values, new(format), scratch, memo, wanted),
        FloatType => Formed<float, FloatingForm<float>>(values, new(format), scratch, memo, wanted),
        DoubleType => Formed<double, FloatingForm<double>>(values, new(format), scratch, memo, wanted),
        Decimal128Type { Scale: >= 0 } decimals => Formed<Int128, DecimalForm>(values, new(format, decimals.Scale), scratch, memo, wanted),
        _ => throw new ArgumentException($"{type.Name} values are not written by a format of numbers."),
    };

    private static ColumnBlock Formed<T, TForm>(in ColumnBlock values, TForm form, BlockScratch scratch, MapMemo? memo, ReadOnlySpan<ulong> wanted) where T : unmanaged where TForm : struct, IMaker =>
        MapKernel.Run(values, StorageTypes.Of<T>(), new EachMade<TForm>(form), scratch, out _, memo, wanted);

    private static long Rows(in ColumnBlock flat, ulong* rows) => rows == null ? flat.Length : Masks.Count(new(rows, Masks.Words(flat.Length)));

    private readonly struct WholeForm<T>(NumberFormat format) : IMaker where T : unmanaged, IBinaryInteger<T>
    {
        private readonly int _most = format.Most(20);

        public long Most(in ColumnBlock flat, ulong* rows) => Rows(flat, rows) * _most;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryShort(in ColumnBlock flat, int row, UInt128* view) => false;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int Write(in ColumnBlock flat, int row, Span<byte> to) => format.Write(((T*)flat.Values)[row], to);
    }

    private readonly struct DecimalForm(NumberFormat format, int scale) : IMaker
    {
        private readonly int _most = format.Most(39 + scale);

        public long Most(in ColumnBlock flat, ulong* rows) => Rows(flat, rows) * _most;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryShort(in ColumnBlock flat, int row, UInt128* view) => false;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int Write(in ColumnBlock flat, int row, Span<byte> to) => format.WriteDecimal(((Int128*)flat.Values)[row], scale, to);
    }

    // A double has up to 309 digits before its point, most have few: as many as the largest has (20 at least).
    private static int WholeDigits<T>(in ColumnBlock flat, ulong* rows) where T : unmanaged, IFloatingPointIeee754<T>
    {
        int length = flat.Length;
        T* values = (T*)flat.Values;
        T largest = T.Zero;
        for (int row = 0; row < length; row++)
        {
            T size = T.Abs(values[row]);
            if (size > largest && T.IsFinite(size) && IsSet(rows, row)) largest = size;
        }
        return Math.Max(20, (int)Math.Log10(Math.Max(double.CreateChecked(largest), 1)) + 2);
    }

    private readonly struct FloatingForm<T>(NumberFormat format) : IMaker where T : unmanaged, IFloatingPointIeee754<T>, IUtf8SpanFormattable
    {
        public long Most(in ColumnBlock flat, ulong* rows) =>
            Rows(flat, rows) * format.Most(format.Notation == NumberNotation.Fixed ? WholeDigits<T>(flat, rows) : 20);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryShort(in ColumnBlock flat, int row, UInt128* view) => false;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int Write(in ColumnBlock flat, int row, Span<byte> to) => format.WriteFloating(((T*)flat.Values)[row], to);
    }

    /// <summary>The first <paramref name="most"/> characters of each text (all of them below 0), filled up to <paramref name="width"/> characters with <paramref name="fill"/>.</summary>
    public static ColumnBlock Filled(in ColumnBlock texts, int most, int width, TextAlign align, ReadOnlyMemory<byte> fill, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        Rewritten(texts, new FilledText(most, width, align, fill), scratch, memo, wanted);

    private readonly struct FilledText(int most, int width, TextAlign align, ReadOnlyMemory<byte> fill) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => checked(text.Length + Missing(Kept(text)) * fill.Length);

        private ReadOnlySpan<byte> Kept(ReadOnlySpan<byte> text) => most < 0 ? text : text[..Utf8Text.CodePointEnd(text, most)];

        // A character has 4 bytes at most: a string of so many bytes is long enough.
        private int Missing(ReadOnlySpan<byte> text) => text.Length >= 4L * width ? 0 : Math.Max(0, width - Utf8Text.CodePoints(text));

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            text = Kept(text);
            int missing = Missing(text), before = align switch { TextAlign.End => missing, TextAlign.Center => missing / 2, _ => 0 };
            ReadOnlySpan<byte> filled = fill.Span;
            int at = NumberFormat.Filled(to, 0, before, filled);
            text.CopyTo(to[at..]);
            return NumberFormat.Filled(to, at + text.Length, missing - before, filled);
        }
    }

    /// <summary>
    /// Each string filled up to the width of its row (<paramref name="widths"/>, an Int64) with the character of its row (<paramref name="fills"/>), behind it or, with
    /// <paramref name="align"/> <see cref="TextAlign.End"/>, before it.
    /// </summary>
    public static ColumnBlock Filled(in ColumnBlock texts, in ColumnBlock widths, in ColumnBlock fills, TextAlign align, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock flat = Flattened(texts, widths.Length, scratch), wide = BlockKernels.Flatten(widths, StorageType.Int64, scratch), put = Flattened(fills, texts.Length, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, wide, scratch);
        flat.Valid = BlockKernels.ValidInBoth(flat, put, scratch);
        return RewrittenByRow(flat, new FilledByRow((long*)wide.Values, put, align), flat.Valid, scratch, room);
    }

    private readonly struct FilledByRow(long* widths, ColumnBlock fills, TextAlign align) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => checked(text.Length + Missing(text, row) * fills.Bytes(row).Length);

        private int Missing(ReadOnlySpan<byte> text, int row) => text.Length >= 4 * widths[row] ? 0 : checked((int)Math.Max(0, widths[row] - Utf8Text.CodePoints(text)));

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            int missing = Missing(text, row), before = align == TextAlign.End ? missing : 0;
            ReadOnlySpan<byte> fill = fills.Bytes(row);
            int at = NumberFormat.Filled(to, 0, before, fill);
            text.CopyTo(to[at..]);
            return NumberFormat.Filled(to, at + text.Length, missing - before, fill);
        }
    }
}
