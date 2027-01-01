namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// The gamma function and the logarithm of its magnitude, which .NET has not, to some units in the last place (near a zero below 0 of the logarithm, to as many of 1).
/// The approximations are those of two libraries free to use: Cephes (Stephen L. Moshier) for the function, and FreeBSD's msun for the logarithm
/// (Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved. Developed at SunPro, a Sun Microsystems, Inc. business. Permission to use, copy,
/// modify, and distribute this software is freely granted, provided that this notice is preserved); see THIRD_PARTY_LICENSES.html.
/// </summary>
internal static class GammaFunction
{
    /// <summary>
    /// (x - 1)! continued to the numbers between: infinity of the sign of a zero, NaN for a negative whole number and for negative infinity, infinity above 171.6.
    /// </summary>
    public static double Gamma(double x)
    {
        if (double.IsNaN(x) || double.IsPositiveInfinity(x)) return x;
        if (double.IsNegativeInfinity(x)) return double.NaN;
        if (x == 0) return 1 / x;
        if (x < 0 && Math.Floor(x) == x) return double.NaN;
        double size = Math.Abs(x);
        if (size > 33)
        {
            if (x > 0) return Stirling(x);
            // By the reflection Γ(x) Γ(-x) = -π / (x sin πx). (Above 171.6 the one is infinity where the other is a number still.)
            double divisor = size * SineOfPi(size);
            return Parity(size) * (size < 171.6 ? Math.PI / divisor / Stirling(size) : Math.Exp(Math.Log(Math.PI / divisor) - OfPositive(size)));
        }

        // Brought from 2 to 3 by Γ(x + 1) = x Γ(x).
        double product = 1;
        while (x >= 3) product *= --x;
        while (x < 0)
        {
            if (x > -1e-9) return product / ((1 + 0.5772156649015329 * x) * x);
            product /= x++;
        }
        while (x < 2)
        {
            if (x < 1e-9) return product / ((1 + 0.5772156649015329 * x) * x);
            product /= x++;
        }
        if (x == 2) return product;
        x -= 2;
        double p = Polynomial(x, [9.99999999999999996796E-1, 4.94214826801497100753E-1, 2.07448227648435975150E-1, 4.76367800457137231464E-2, 1.04213797561761569935E-2, 1.19135147006586384913E-3, 1.60119522476751861407E-4]);
        double q = Polynomial(x, [1.00000000000000000320E0, 7.14304917030273074085E-2, -2.34591795718243348568E-1, 3.58236398605498653373E-2, 1.18139785222060435552E-2, -4.45641913851797240494E-3, 5.39605580493303397842E-4, -2.31581873324120129819E-5]);
        return product * p / q;
    }

    /// <summary>The natural logarithm of |Γ(x)|: infinity for 0, for a negative whole number and for both infinities.</summary>
    public static double LogGamma(double x)
    {
        if (double.IsNaN(x)) return x;
        if (double.IsInfinity(x) || x == 0) return double.PositiveInfinity;
        double size = Math.Abs(x);
        if (size < 8.470329472543003e-22) return -Math.Log(size);
        if (x > 0) return OfPositive(x);
        if (Math.Floor(x) == x) return double.PositiveInfinity;
        return Math.Log(Math.PI / (SineOfPi(size) * size)) - OfPositive(size);
    }

    private static double OfPositive(double x)
    {
        if (x is 1 or 2) return 0;
        if (x < 2)
        {
            // (Each range by the point it is near: 1, the least value at 1.46, 2; below 0.9 one further on, by lnΓ(x) = lnΓ(x + 1) - ln x.)
            if (x <= 0.9)
            {
                double near = x >= 0.7316 ? NearTwo(1 - x) : x >= 0.23164 ? NearLeast(x - (Least - 1)) : NearOne(x);
                return near - Math.Log(x);
            }
            return x >= 1.7316 ? NearTwo(2 - x) : x >= 1.23 ? NearLeast(x - Least) : NearOne(x - 1);
        }
        if (x < 8)
        {
            double whole = Math.Floor(x), y = x - whole;
            double p = y * Polynomial(y, [-7.72156649015328655494e-02, 2.14982415960608852501e-01, 3.25778796408930981787e-01, 1.46350472652464452805e-01, 2.66422703033638609560e-02, 1.84028451407337715652e-03, 3.19475326584100867617e-05]);
            double q = Polynomial(y, [1, 1.39200533467621045958e+00, 7.21935547567138069525e-01, 1.71933865632803078993e-01, 1.86459191715652901344e-02, 7.77942496381893596434e-04, 7.32668430744625636189e-06]);
            double product = 1;
            for (double n = whole - 1; n >= 2; n--) product *= y + n;
            return 0.5 * y + p / q + (product == 1 ? 0 : Math.Log(product));
        }
        double log = Math.Log(x);
        if (x >= 288230376151711744) return x * (log - 1);
        double z = 1 / x;
        double w = 4.18938533204672725052e-01 + z * Polynomial(z * z, [8.33333333333329678849e-02, -2.77777777728775536470e-03, 7.93650558643019558500e-04, -5.95187557450339963135e-04, 8.36339918996282139126e-04, -1.63092934096575273989e-03]);
        return (x - 0.5) * (log - 1) + w;
    }

    // Where the function is least above 0.
    private const double Least = 1.46163214496836224576e+00;

    private static double NearTwo(double y)
    {
        double z = y * y;
        double even = Polynomial(z, [7.72156649015328655494e-02, 6.73523010531292681824e-02, 7.38555086081402883957e-03, 1.19270763183362067845e-03, 2.20862790713908385557e-04, 2.52144565451257326939e-05]);
        double odd = z * Polynomial(z, [3.22467033424113591611e-01, 2.05808084325167332806e-02, 2.89051383673415629091e-03, 5.10069792153511336608e-04, 1.08011567247583939954e-04, 4.48640949618915160150e-05]);
        return y * even + odd - 0.5 * y;
    }

    private static double NearLeast(double y)
    {
        double z = y * y, w = z * y;
        double first = Polynomial(w, [4.83836122723810047042e-01, -3.27885410759859649565e-02, 6.10053870246291332635e-03, -1.40346469989232843813e-03, 3.15632070903625950361e-04]);
        double second = Polynomial(w, [-1.47587722994593911752e-01, 1.79706750811820387126e-02, -3.68452016781138256760e-03, 8.81081882437654011382e-04, -3.12754168375120860518e-04]);
        double third = Polynomial(w, [6.46249402391333854778e-02, -1.03142241298341437450e-02, 2.25964780900612472250e-03, -5.38595305356740546715e-04, 3.35529192635519073543e-04]);
        double p = z * first - (-3.63867699703950536541e-18 - w * (second + y * third));
        return -1.21486290535849611461e-01 + p;
    }

    private static double NearOne(double y)
    {
        double p = y * Polynomial(y, [-7.72156649015328655494e-02, 6.32827064025093366517e-01, 1.45492250137234768737e+00, 9.77717527963372745603e-01, 2.28963728064692451092e-01, 1.33810918536787660377e-02]);
        double q = Polynomial(y, [1, 2.45597793713041134822e+00, 2.12848976379893395361e+00, 7.69285150456672783825e-01, 1.04222645593369134254e-01, 3.21709242282423911810e-03]);
        return -0.5 * y + p / q;
    }

    // √(2π) x^(x - 1/2) e^-x with its correction, above 33.
    private static double Stirling(double x)
    {
        if (x > 171.7) return double.PositiveInfinity;
        double w = 1 / x;
        w = 1 + w * Polynomial(w, [8.33333333333482257126E-2, 3.47222221605458667310E-3, -2.68132617805781232825E-3, -2.29549961613378126380E-4, 7.87311395793093628397E-4]);
        double y = Math.Exp(x);
        if (x > 143.01608)
        {
            // (The power alone would be infinity.)
            double half = Math.Pow(x, 0.5 * x - 0.25);
            y = half * (half / y);
        }
        else y = Math.Pow(x, x - 0.5) / y;
        return 2.50662827463100050242 * y * w;
    }

    /// <summary>|sin πx|, exact in what of x is no whole number.</summary>
    private static double SineOfPi(double x)
    {
        double rest = x - Math.Floor(x);
        return Math.Sin(Math.PI * (rest > 0.5 ? 1 - rest : rest));
    }

    /// <summary>The sign of Γ(-x), x above 0 and not whole: below 0 from 0 to 1, above from 1 to 2, and so on.</summary>
    private static int Parity(double x) => Math.Floor(x) % 2 == 0 ? -1 : 1;

    private static double Polynomial(double x, ReadOnlySpan<double> coefficients)
    {
        double sum = 0;
        for (int i = coefficients.Length - 1; i >= 0; i--) sum = sum * x + coefficients[i];
        return sum;
    }
}
