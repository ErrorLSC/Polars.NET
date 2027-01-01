namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// The upper ends of bins of one width between two numbers, as DuckDB's <c>equi_width_bins</c> makes them: from the greatest down, a width apart, as long as they are above the least.
/// <c>isNice</c> makes the width 1, 2 or 5 times a power of ten and the last end a multiple of it, which may take a bin more or fewer, up to twice as many.
/// </summary>
internal static class EquiWidthBins
{
    /// <summary>The most bins there may be.</summary>
    public const int Most = 1_000_000;

    /// <summary>Writes the ends, from the last to the first, to <paramref name="ends"/> where it is not empty: how many there are; below 0 where there are no bins (none asked for, or too many, or the greatest below the least).</summary>
    public static int Of(long least, long greatest, long bins, bool isNice, Span<long> ends)
    {
        if (bins is < 1 or > Most || greatest < least) return -1;
        bool writes = !ends.IsEmpty;
        if (least == greatest)
        {
            if (writes) ends[0] = greatest;
            return 1;
        }
        // (In thousandths, so that the ends of bins whose width is no whole number are not all off.)
        Int128 low = (Int128)least * 1000, top = (Int128)greatest * 1000, width = Int128.Max(1, (top - low) / bins);
        if (isNice)
        {
            width = Int128.Max(1, Nice(width));
            top = (top + width - 1) / width * width;
            bins *= 2;
        }
        int count = 0;
        long last = 0;
        for (Int128 at = top; at > low; at -= width)
        {
            Int128 whole = at / 1000;
            // (Rounded up beyond what the type holds, the last end is the greatest number itself.)
            long end = whole > long.MaxValue ? greatest : (long)whole;
            if (count > 0 && end == last) continue;
            if (count >= bins) break;
            if (writes) ends[count] = end;
            last = end;
            count++;
        }
        return count;

        static Int128 Nice(Int128 width)
        {
            Int128 power = 1;
            while (power < width) power *= 10;
            if (power > 1) power /= 10;
            Int128 two = Nearest(power * 3 <= width ? power * 10 : power * 2), five = Nearest(power * 2 <= width ? power * 5 : power);
            return Int128.Abs(width - two) < Int128.Abs(width - five) ? two : five;

            Int128 Nearest(Int128 unit) => (width + unit / 2) / unit * unit;
        }
    }

    /// <inheritdoc cref="Of(long, long, long, bool, Span{long})"/>
    public static int Of(double least, double greatest, long bins, bool isNice, Span<double> ends)
    {
        if (bins is < 1 or > Most || !double.IsFinite(least) || !double.IsFinite(greatest) || greatest < least) return -1;
        bool writes = !ends.IsEmpty;
        if (least == greatest)
        {
            if (writes) ends[0] = greatest;
            return 1;
        }
        double top = greatest, width = (greatest - least) / bins, scale = 1;
        if (!double.IsFinite(width)) return -1;
        if (isNice)
        {
            double power = PowerBelow(width);
            double two = Nearest(power * 3 <= width ? power * 10 : power * 2), five = Nearest(power * 2 <= width ? power * 5 : power);
            width = Math.Abs(width - two) < Math.Abs(width - five) ? two : five;
            double raised = Math.Ceiling(greatest / width) * width;
            if (double.IsFinite(raised)) top = raised;
            bins *= 2;
            scale = 10 / PowerBelow(width);
        }
        int count = 0;
        double last = 0;
        for (double at = top; at > least; at -= width)
        {
            // (What the subtractions have added is rounded off.)
            double end = isNice && double.IsFinite(at * scale) && double.IsFinite(scale) ? Math.Round(at * scale, MidpointRounding.AwayFromZero) / scale : at;
            bool isSame = count > 0 && end == last;
            if (!isSame)
            {
                if (end <= least || count >= bins) break;
                if (writes) ends[count] = end;
                last = end;
                count++;
            }
            // (A width too small beside the numbers leads nowhere.)
            if (at - width == at) break;
        }
        return count;

        double Nearest(double unit) => Math.Round(width / unit, MidpointRounding.AwayFromZero) * unit;

        static double PowerBelow(double value)
        {
            double power = 1;
            if (value < 1)
            {
                while (power > value && power > 0) power /= 10;
                return power;
            }
            while (power < value) power *= 10;
            return power / 10;
        }
    }
}
