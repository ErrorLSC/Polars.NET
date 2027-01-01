using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Unicode;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// A format string of .NET's for numbers with the symbols of a culture, by which numbers are written as <c>ToString(format, symbols)</c> writes them: by .NET itself, in UTF-8.
/// </summary>
/// <param name="format">A standard or a custom format; empty: as ToString() without one.</param>
/// <param name="symbols">The symbols of the culture.</param>
/// <param name="places">The most digits the format asks for by a number behind its letter.</param>
/// <param name="writesAllDigits">Whether a number is written with all the digits before its point, however many: never with an exponent.</param>
/// <param name="mostScale">The most places the format moves the point to the right (2 for percents).</param>
internal sealed unsafe class DotNetNumberFormat(string format, NumberFormatInfo symbols, int places = 0, bool writesAllDigits = false, int mostScale = 0)
{
    // .NET refuses half of a character of two units among the text of a format where it writes UTF-8.
    private readonly bool _inUnits = format.AsSpan().ContainsAnyInRange('\uD800', '\uDFFF');

    private readonly NumberFormatInfo _symbols = NumberFormatInfo.ReadOnly(symbols);

    private readonly int _separator = Math.Max(Encoding.UTF8.GetByteCount(symbols.NumberGroupSeparator), Encoding.UTF8.GetByteCount(symbols.PercentGroupSeparator));

    // The text of the format, the shortest digits of a number with an exponent, and each symbol once.
    private readonly int _around = Encoding.UTF8.GetMaxByteCount(format.Length) + places + Math.Max(0, mostScale) + 40 + Encoding.UTF8.GetByteCount(string.Concat(
        [symbols.NegativeSign, symbols.NegativeSign, symbols.PositiveSign, symbols.NumberDecimalSeparator, symbols.PercentDecimalSeparator, symbols.PercentSymbol, symbols.NaNSymbol, symbols.PositiveInfinitySymbol, symbols.NegativeInfinitySymbol]));

    public bool WritesAllDigits => writesAllDigits;

    /// <summary>The most bytes a number of <paramref name="whole"/> digits before the point takes.</summary>
    public int Most(int whole) => checked((whole + format.Length + Math.Max(0, mostScale)) * (1 + _separator) + _around);

    /// <summary>Writes <paramref name="value"/> to the start of <paramref name="to"/> (<see cref="Most"/> bytes at least): the bytes written.</summary>
    public int Write<T>(T value, Span<byte> to) where T : INumberBase<T>
    {
        if (_inUnits) return WriteUnits(value, to);
        return value.TryFormat(to, out int written, format, _symbols) ? written : throw new InvalidOperationException($"A number by the format {format} takes more than {to.Length} bytes.");
    }

    private int WriteUnits<T>(T value, Span<byte> to) where T : INumberBase<T>
    {
        // (No more units than bytes; .NET's largest number has 309 digits.)
        int most = Most(312);
        char* units = (char*)NativeMemoryPool.Alloc(2L * most);
        try
        {
            if (!value.TryFormat(new Span<char>(units, most), out int count, format, _symbols)) throw new InvalidOperationException($"A number by the format {format} takes more than {most} characters.");
            Utf8.FromUtf16(new(units, count), to, out _, out int written);
            return written;
        }
        finally
        {
            NativeMemoryPool.Free(units);
        }
    }
}
