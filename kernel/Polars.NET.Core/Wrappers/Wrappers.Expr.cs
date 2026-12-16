using System.Runtime.InteropServices;
using Polars.NET.Core.Native;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Kaminari.Sazanami.Text;

namespace Polars.NET.Core.Wrappers;

public readonly partial struct PolarsWrapper
{
    // Unary Nodes
    private static ExprHandle UnaryOp(Func<ExprHandle, ExprHandle> op, ExprHandle expr)
    {
        var h = op(expr);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    private static ExprHandle UnaryBoolOp(Func<ExprHandle, bool, ExprHandle> op, ExprHandle expr, bool arg)
    {
        var h = op(expr, arg);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // Binary Nodes
    private static ExprHandle BinaryOp(Func<ExprHandle, ExprHandle, ExprHandle> op, ExprHandle l, ExprHandle r)
    {
        var h = op(l, r);
        l.TransferOwnership();
        r.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle RollingOp(Func<ExprHandle, string, UIntPtr, double[]?, UIntPtr, bool, ExprHandle> op, ExprHandle expr, string windowSize, int minPeriods, double[]? weights, bool center)
    {
        UIntPtr len = weights != null ? (UIntPtr)weights.Length : UIntPtr.Zero;
        var h = op(expr, windowSize, (UIntPtr)minPeriods, weights, len, center);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    private static ExprHandle RollingByOp(Func<ExprHandle, string, UIntPtr, ExprHandle, PlClosedInterval, ExprHandle> op, ExprHandle expr, string windowSize, int minPeriods, ExprHandle by, PlClosedInterval closed)
    {
        var h = op(expr, windowSize, (UIntPtr)minPeriods, by, closed);
        expr.TransferOwnership();
        by.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // --- Expr Ops ---
    // Leaf Nodes
    public static ExprHandle Col(string name)
    {
        // A null name would reach the engine as a null pointer (a panic there).
        ArgumentNullException.ThrowIfNull(name);
        return ErrorHelper.Check(NativeBindings.pl_expr_col(name));
    }
    public static ExprHandle Lit(sbyte val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_i8(val));
    public static ExprHandle Lit(byte val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_u8(val));
    public static ExprHandle Lit(short val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_i16(val));
    public static ExprHandle Lit(ushort val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_u16(val));
    public static ExprHandle Lit(int val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_i32(val));
    public static ExprHandle Lit(uint val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_u32(val));
    public static ExprHandle Lit(long val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_i64(val));
    public static ExprHandle Lit(ulong val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_u64(val));
    public static ExprHandle Lit(Int128 value)
    {
        // Lower 64 bits：
        ulong lowPart = (ulong)value;

        // Upper 64 bits
        long highPart = (long)(value >> 64);
        return ErrorHelper.Check(NativeBindings.pl_expr_lit_i128(lowPart, highPart));
    }

    // public static ExprHandle Lit(UInt128 value)
    // {
    //     ulong low = (ulong)value;        
    //     ulong high = (ulong)(value >> 64); 

    //     var handle = NativeBindings.pl_expr_lit_u128(low, high);
    //     return ErrorHelper.Check(handle);
    // }

    public static ExprHandle Lit(string val) => val.Contains('\0') ? LitWithNul(val) : ErrorHelper.Check(NativeBindings.pl_expr_lit_str(val));

    /// <summary>A text holding NUL characters, which a C string would end at: its UTF-8 bytes and their count.</summary>
    private static unsafe ExprHandle LitWithNul(string val)
    {
        nint utf8 = Marshal.StringToCoTaskMemUTF8(val);
        try
        {
            return ErrorHelper.Check(NativeBindings.pl_expr_lit_str_utf8((byte*)utf8, (nuint)System.Text.Encoding.UTF8.GetByteCount(val)));
        }
        finally
        {
            Marshal.FreeCoTaskMem(utf8);
        }
    }
    public static ExprHandle Lit(double val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_f64(val));
    public static ExprHandle Lit(float val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_f32(val));
    public static ExprHandle Lit(Half val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_f16(val));
    public static ExprHandle Lit(bool val) => ErrorHelper.Check(NativeBindings.pl_expr_lit_bool(val));
    public static ExprHandle LitNull() => ErrorHelper.Check(NativeBindings.pl_expr_lit_null());
    public static ExprHandle Lit(DateTime dt)
    {
        long micros = EpochUnits.MicrosOfTicks(dt.Ticks);
        return ErrorHelper.Check(NativeBindings.pl_expr_lit_datetime(micros));
    }
    public static ExprHandle Lit(DateTimeOffset value)
    {
        long micros = EpochUnits.MicrosOfTicks(value.UtcTicks);
        return ErrorHelper.Check(NativeBindings.pl_expr_lit_datetime(micros));
    }
    public static ExprHandle Lit(DateOnly value)
    {
        int daysSinceEpoch = value.DayNumber - IsoTemporal.UnixEpochDayNumber;

        return ErrorHelper.Check(NativeBindings.pl_expr_lit_date(daysSinceEpoch));
    }
    public static ExprHandle Lit(TimeOnly value)
    {
        long nanoseconds = value.Ticks * 100;

        return ErrorHelper.Check(NativeBindings.pl_expr_lit_time(nanoseconds));
    }
    public static ExprHandle Lit(TimeSpan value)
    {
        // .NET Ticks = 100 ns
        // Target Unit = 1 us = 1000 ns
        // Conversion: Ticks / 10
        long microseconds = value.Ticks / 10;

        return ErrorHelper.Check(NativeBindings.pl_expr_lit_duration(microseconds));
    }
    public static ExprHandle Lit(decimal value)
    {
        // Get decimal binary part
        // bits[0] = low, bits[1] = mid, bits[2] = high, bits[3] = flags (sign & scale)
        int[] bits = decimal.GetBits(value);
        byte scale = (byte)((bits[3] >> 16) & 0x7F);

        ulong low64 = (uint)bits[0] | ((ulong)(uint)bits[1] << 32);
        ulong high32 = (uint)bits[2];

        Int128 unscaled = new(high32, low64);

        if ((bits[3] & 0x80000000) != 0)
        {
            unscaled = -unscaled;
        }

        // ==========================================
        // Deassemble Int128 into High/Low
        // ==========================================
        ulong lowPart = (ulong)unscaled;
        long highPart = (long)(unscaled >> 64);
        return ErrorHelper.Check(NativeBindings.pl_expr_lit_decimal(lowPart, highPart, scale));
    }
    public static ExprHandle Lit(SeriesHandle serieshandle)
    {
        var h = NativeBindings.pl_expr_lit_series(serieshandle);
        serieshandle.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // Alias
    public static ExprHandle Alias(ExprHandle expr, string name)
    {
        var h = NativeBindings.pl_expr_alias(expr, name);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle UndoAlias(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_meta_undo_aliases, expr);
    public static ExprHandle UpperBound(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_upper_bound, e);
    public static ExprHandle LowerBound(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_lower_bound, e);
    // Reverse
    public static ExprHandle Reverse(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_reverse, e);
    // Aggregate
    public static ExprHandle First(ExprHandle e, bool ignoreNulls)
    {
        if (ignoreNulls == true)
        {
            var h = NativeBindings.pl_expr_first_non_null(e);
            e.TransferOwnership();
            return ErrorHelper.Check(h);
        }
        else
        {
            var h = NativeBindings.pl_expr_first(e);
            e.TransferOwnership();
            return ErrorHelper.Check(h);
        }
    }
    public static ExprHandle Last(ExprHandle e, bool ignoreNulls)
    {
        if (ignoreNulls == true)
        {
            var h = NativeBindings.pl_expr_last_non_null(e);
            e.TransferOwnership();
            return ErrorHelper.Check(h);
        }
        else
        {
            var h = NativeBindings.pl_expr_last(e);
            e.TransferOwnership();
            return ErrorHelper.Check(h);
        }
    }
    public static ExprHandle Head(ExprHandle e, int n)
    {
        if (n < 0)
            throw new ArgumentOutOfRangeException(nameof(n), "Length must be non-negative.");

        var h = NativeBindings.pl_expr_head(e, (nuint)n);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle Tail(ExprHandle e, int n)
    {
        if (n < 0)
            throw new ArgumentOutOfRangeException(nameof(n), "Length must be non-negative.");

        var h = NativeBindings.pl_expr_tail(e, (nuint)n);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle All(ExprHandle e, bool ignoreNulls) => UnaryBoolOp(NativeBindings.pl_expr_all, e, ignoreNulls);
    public static ExprHandle Any(ExprHandle e, bool ignoreNulls) => UnaryBoolOp(NativeBindings.pl_expr_any, e, ignoreNulls);
    public static ExprHandle Item(ExprHandle e, bool allowEmpty) => UnaryBoolOp(NativeBindings.pl_expr_item, e, allowEmpty);
    public static ExprHandle Sum(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_sum, e);
    public static ExprHandle Mean(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_mean, e);
    public static ExprHandle Max(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_max, e);
    public static ExprHandle NanMax(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_nan_max, e);
    public static ExprHandle NanMin(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_nan_min, e);
    public static ExprHandle Rle(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_rle, e);
    public static ExprHandle RleId(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_rle_id, e);
    public static ExprHandle PeakMax(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_peak_max, e);
    public static ExprHandle PeakMin(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_peak_min, e);
    public static ExprHandle BitwiseAnd(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_bitwise_and, e);
    public static ExprHandle BitwiseOr(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_bitwise_or, e);
    public static ExprHandle BitwiseXor(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_bitwise_xor, e);
    public static ExprHandle BitwiseCountOnes(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_bitwise_count_ones, e);
    public static ExprHandle BitwiseCountZeros(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_bitwise_count_zeros, e);
    public static ExprHandle BitwiseLeadingOnes(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_bitwise_leading_ones, e);
    public static ExprHandle BitwiseLeadingZeros(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_bitwise_leading_zeros, e);
    public static ExprHandle BitwiseTrailingOnes(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_bitwise_trailing_ones, e);
    public static ExprHandle BitwiseTrailingZeros(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_bitwise_trailing_zeros, e);
    public static ExprHandle MaxBy(ExprHandle expr, ExprHandle by)
        => BinaryOp(NativeBindings.pl_expr_max_by, expr, by);
    public static ExprHandle MinBy(ExprHandle expr, ExprHandle by)
        => BinaryOp(NativeBindings.pl_expr_min_by, expr, by);
    public static ExprHandle Min(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_min, e);
    public static ExprHandle Abs(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_abs, e);
    public static ExprHandle NullCount(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_null_count, e);
    public static ExprHandle NUnique(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_n_unique, e);
    public static ExprHandle ApproxNUnique(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_approx_n_unique, e);
    public static ExprHandle Product(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_product, e);
    public static ExprHandle Skew(ExprHandle e, bool bias) => UnaryBoolOp(NativeBindings.pl_expr_skew, e, bias);
    public static ExprHandle Kurtosis(ExprHandle e, bool fisher, bool bias)
    {
        var h = NativeBindings.pl_expr_kurtosis(e, fisher, bias);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle PctChange(ExprHandle e, long n)
    {
        var h = NativeBindings.pl_expr_pct_change(e, n);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static unsafe ExprHandle Rank(ExprHandle e, PlRankMethod method, bool descending, ulong? seed)
    {
        ulong seedValue = seed.GetValueOrDefault();
        ulong* pSeed = seed.HasValue ? &seedValue : null;
        var h = NativeBindings.pl_expr_rank(e, method, descending, pSeed);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle Cut(
        ExprHandle expr,
        ReadOnlySpan<double> breaks,
        string[]? labels,
        bool leftClosed,
        bool includeBreaks)
    {
        ref double breaksRef = ref MemoryMarshal.GetReference(breaks);
        nuint breaksLen = (nuint)breaks.Length;
        nuint labelsLen = labels == null ? 0 : (nuint)labels.Length;

        var h = NativeBindings.pl_expr_cut(
            expr,
            ref breaksRef,
            breaksLen,
            labels,
            labelsLen,
            leftClosed,
            includeBreaks
        );

        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle QCut(
        ExprHandle expr,
        ReadOnlySpan<double> probs,
        string[]? labels,
        bool leftClosed,
        bool allowDuplicates,
        bool includeBreaks)
    {
        ref double probsRef = ref MemoryMarshal.GetReference(probs);
        nuint probsLen = (nuint)probs.Length;
        nuint labelsLen = labels == null ? 0 : (nuint)labels.Length;

        var h = NativeBindings.pl_expr_qcut(
            expr,
            ref probsRef,
            probsLen,
            labels,
            labelsLen,
            leftClosed,
            allowDuplicates,
            includeBreaks
        );

        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle QCutUniform(
        ExprHandle expr,
        nuint nBins,
        string[]? labels,
        bool leftClosed,
        bool allowDuplicates,
        bool includeBreaks)
    {
        nuint labelsLen = labels == null ? 0 : (nuint)labels.Length;

        var h = NativeBindings.pl_expr_qcut_uniform(
            expr,
            nBins,
            labels,
            labelsLen,
            leftClosed,
            allowDuplicates,
            includeBreaks
        );

        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExtTo(ExprHandle expr, DataTypeExprHandle dtype)
    {
        var h = NativeBindings.pl_expr_ext_to(expr, dtype);
        expr.TransferOwnership();
        dtype.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExtStorage(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_ext_storage, expr);
    // Cumulative Functions
    public static ExprHandle CumSum(ExprHandle e, bool reverse) => UnaryBoolOp(NativeBindings.pl_expr_cum_sum, e, reverse);
    public static ExprHandle CumMax(ExprHandle e, bool reverse) => UnaryBoolOp(NativeBindings.pl_expr_cum_max, e, reverse);
    public static ExprHandle CumMin(ExprHandle e, bool reverse) => UnaryBoolOp(NativeBindings.pl_expr_cum_min, e, reverse);
    public static ExprHandle CumProd(ExprHandle e, bool reverse) => UnaryBoolOp(NativeBindings.pl_expr_cum_prod, e, reverse);
    public static ExprHandle CumCount(ExprHandle e, bool reverse) => UnaryBoolOp(NativeBindings.pl_expr_cum_count, e, reverse);
    public static ExprHandle CumulativeEval(ExprHandle e, ExprHandle eval, int minSamples)
    {
        var h = NativeBindings.pl_expr_cumulative_eval(e, eval, (nuint)minSamples);
        e.TransferOwnership();
        eval.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // EWM Functions
    public static ExprHandle EwmMean(ExprHandle e, double alpha, bool adjust, bool bias, int minPeriods, bool ignoreNulls)
    {
        var h = NativeBindings.pl_expr_ewm_mean(e, alpha, adjust, bias, (UIntPtr)minPeriods, ignoreNulls);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle EwmStd(ExprHandle e, double alpha, bool adjust, bool bias, int minPeriods, bool ignoreNulls)
    {
        var h = NativeBindings.pl_expr_ewm_std(e, alpha, adjust, bias, (UIntPtr)minPeriods, ignoreNulls);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle EwmVar(ExprHandle e, double alpha, bool adjust, bool bias, int minPeriods, bool ignoreNulls)
    {
        var h = NativeBindings.pl_expr_ewm_var(e, alpha, adjust, bias, (UIntPtr)minPeriods, ignoreNulls);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle EwmSum(ExprHandle e, double alpha, bool adjust, bool bias, int minPeriods, bool ignoreNulls)
    {
        var h = NativeBindings.pl_expr_ewm_sum(e, alpha, adjust, bias, (UIntPtr)minPeriods, ignoreNulls);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle EwmMeanBy(ExprHandle e, ExprHandle by, string halfLife)
    {
        var h = NativeBindings.pl_expr_ewm_mean_by(e, by, halfLife);
        e.TransferOwnership();
        by.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle EwmSumBy(ExprHandle e, ExprHandle by, string halfLife)
    {
        var h = NativeBindings.pl_expr_ewm_sum_by(e, by, halfLife);
        e.TransferOwnership();
        by.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // Is_In
    public static ExprHandle IsIn(ExprHandle expr, ExprHandle otherExpr, bool nullsEqual)
    {
        var h = NativeBindings.pl_expr_is_in(expr, otherExpr, nullsEqual);
        expr.TransferOwnership();
        otherExpr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle Filter(ExprHandle expr, ExprHandle predicate)
        => BinaryOp(NativeBindings.pl_expr_filter, expr, predicate);

    // String Ops
    public static ExprHandle ConcatString(ExprHandle[] exprs, string separator, bool ignoreNulls)
    {
        var ptrs = HandlesToPtrs(exprs);
        return ErrorHelper.Check(NativeBindings.pl_concat_str(
            ptrs, (UIntPtr)exprs.Length,
            separator, ignoreNulls
        ));
    }
    public static ExprHandle FormatString(string format, ExprHandle[] exprs)
    {
        var ptrs = HandlesToPtrs(exprs);
        return ErrorHelper.Check(NativeBindings.pl_format_str(
            format, ptrs, (UIntPtr)exprs.Length
        ));
    }

    // Compare
    public static ExprHandle Eq(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_eq, l, r);
    public static ExprHandle EqMissing(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_eq_missing, l, r);
    public static ExprHandle Neq(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_neq, l, r);
    public static ExprHandle NeqMissing(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_neq_missing, l, r);
    public static ExprHandle Gt(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_gt, l, r);
    public static ExprHandle GtEq(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_gt_eq, l, r);
    public static ExprHandle Lt(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_lt, l, r);
    public static ExprHandle LtEq(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_lt_eq, l, r);
    // Arithmetic
    public static ExprHandle Add(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_add, l, r);
    public static ExprHandle Sub(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_sub, l, r);
    public static ExprHandle Div(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_div, l, r);
    public static ExprHandle FloorDiv(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_floor_div, l, r);
    public static ExprHandle Rem(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_rem, l, r);
    public static ExprHandle Mul(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_mul, l, r);
    public static ExprHandle Neg(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_neg, e);
    /// <summary>.NET division: over integers it truncates toward zero and a zero divisor gives null; over floats the IEEE quotient.</summary>
    public static ExprHandle DotNetDiv(ExprHandle left, ExprHandle right) => BinaryOp(NativeBindings.pl_expr_dotnet_div, left, right);

    /// <summary>
    /// .NET's <see cref="Math.Pow"/> (<see cref="MathF.Pow"/> of two Float32 values), element by element: the C library's
    /// pow. The engine's own power takes a constant exponent of 0.5 as a square root and small integer ones as repeated
    /// products, which differ from it ((-inf)^0.5, (-0)^0.5, the last digit of x^3).
    /// </summary>
    public static ExprHandle DotNetPow(ExprHandle left, ExprHandle right) => BinaryOp(NativeBindings.pl_expr_dotnet_pow, left, right);

    /// <summary>.NET remainder (<c>%</c>): carries the dividend's sign, for integers, floats and decimals.</summary>
    public static ExprHandle DotNetRem(ExprHandle left, ExprHandle right) => BinaryOp(NativeBindings.pl_expr_dotnet_rem, left, right);

    /// <summary>
    /// An Int64 key ordering floating values as .NET does: NaN before every number, -0.0 equal to 0.0; null for null.
    /// </summary>
    public static ExprHandle DotNetFloatOrderKey(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_dotnet_float_order_key, expr);

    /// <summary>The UTF-16 code of each .NET char stored as text (Int32); null for null.</summary>
    public static ExprHandle DotNetCharCode(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_dotnet_char_code, expr);

    /// <summary>The char of each code from 0 to 65535 as text (a lone surrogate is U+FFFD); null outside.</summary>
    public static ExprHandle DotNetCharOfCode(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_dotnet_char_of_code, expr);

    /// <summary>String.CompareOrdinal of two texts (Int32), null before any text.</summary>
    public static ExprHandle DotNetCompareOrdinal(ExprHandle left, ExprHandle right) => BinaryOp(NativeBindings.pl_expr_dotnet_compare_ordinal, left, right);

    /// <summary>String.Compare(a, b, OrdinalIgnoreCase) of two texts (Int32), null before any text.</summary>
    public static ExprHandle DotNetCompareOrdinalIgnoreCase(ExprHandle left, ExprHandle right) => BinaryOp(NativeBindings.pl_expr_dotnet_compare_ordinal_ignore_case, left, right);

    /// <summary>Texts folded as OrdinalIgnoreCase compares them (each character's invariant upper case, U+017F kept).</summary>
    public static ExprHandle DotNetFoldOrdinal(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_dotnet_fold_ordinal, expr);

    /// <summary>The date of each year, month and day (integers), null where .NET's DateOnly constructor throws.</summary>
    public static ExprHandle DotNetDateFromParts(ExprHandle year, ExprHandle month, ExprHandle day)
    {
        var h = NativeBindings.pl_expr_dotnet_date_from_parts(year, month, day);
        year.TransferOwnership();
        month.TransferOwnership();
        day.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>Whether the sign bit of a floating value is set (double.IsNegative).</summary>
    public static ExprHandle DotNetSignBit(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_dotnet_sign_bit, expr);

    /// <summary>.NET's ToString("X") (<paramref name="upper"/>) or ("x") of an integer: its two's complement in its type's width for a negative value.</summary>
    public static ExprHandle DotNetIntegerHex(ExprHandle expr, bool upper)
    {
        var h = NativeBindings.pl_expr_dotnet_integer_hex(expr, upper);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>Math.Log10, Log2, Asinh, Acosh, Atanh (<paramref name="op"/> 0 to 4) of a double, as the C runtime computes them.</summary>
    public static ExprHandle DotNetMath(ExprHandle expr, int op)
    {
        var h = NativeBindings.pl_expr_dotnet_math(expr, op);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>Math.ILogB of a double, an int (int.MinValue for zero, int.MaxValue for NaN and the infinities).</summary>
    public static ExprHandle DotNetILogB(ExprHandle x)
    {
        var h = NativeBindings.pl_expr_dotnet_math_of1(x, 0, 0, 3);
        x.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>Math.IEEERemainder (<paramref name="op"/> 0) or Math.ScaleB (1, <paramref name="b"/> an int) of doubles, as .NET computes them.</summary>
    public static ExprHandle DotNetMath(ExprHandle a, ExprHandle b, int op)
    {
        var h = NativeBindings.pl_expr_dotnet_math_of2(a, b, 0, op);
        a.TransferOwnership();
        b.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>Math.FusedMultiplyAdd(a, b, c) of doubles: a × b + c rounded once.</summary>
    public static ExprHandle DotNetFusedMultiplyAdd(ExprHandle a, ExprHandle b, ExprHandle c)
    {
        var h = NativeBindings.pl_expr_dotnet_math_of3(a, b, c, 2);
        a.TransferOwnership();
        b.TransferOwnership();
        c.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>
    /// ANSI SQL's checked division of <paramref name="left"/> by <paramref name="right"/>, element by element: null where
    /// an operand is null; a zero divisor (0, -0.0) of a non-null dividend fails with a
    /// <see cref="DivideByZeroException"/>, a result out of range (MinValue div -1, a decimal beyond its precision) with
    /// an <see cref="OverflowException"/>. Integers and floats are taken in their supertype; decimal operands give
    /// Decimal(<paramref name="precision"/>, <paramref name="scale"/>) (pass a negative precision for other types).
    /// Null the dividend on the rows that must not be checked.
    /// </summary>
    /// <summary>
    /// The expression as <paramref name="target"/>, failing with .NET's InvalidCastException, which names the value,
    /// on the first value that does not convert (text that is no number or date, a value beyond the target's range);
    /// null stays null. The data type is borrowed.
    /// </summary>
    public static ExprHandle CheckedCast(ExprHandle expr, DataTypeHandle target)
    {
        var h = NativeBindings.pl_expr_checked_cast(expr, target);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle CheckedDiv(ExprHandle left, ExprHandle right, PlCheckedDivision kind, int precision = -1, int scale = 0)
    {
        var h = NativeBindings.pl_expr_checked_div(left, right, (int)kind, precision, scale);
        left.TransferOwnership();
        right.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>
    /// .NET checked narrowing of an integer, decimal or floating expression (truncated toward zero) to the integer type
    /// <paramref name="target"/>, element by element: each value as the target, or, when one leaves its range (or is
    /// NaN), an <see cref="OverflowException"/> (null with <paramref name="nullOnOverflow"/>); null stays null. In a
    /// group context it narrows each group's value (an exact wide sum taken back to its result type).
    /// </summary>
    public static ExprHandle DotNetCheckedNarrow(ExprHandle expr, PlDataType target, bool nullOnOverflow)
    {
        var h = NativeBindings.pl_expr_dotnet_checked_narrow(expr, (int)target, nullOnOverflow);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>
    /// A decimal expression as <paramref name="target"/> (<see cref="PlDataType.Float32"/> or
    /// <see cref="PlDataType.Float64"/>), each value correctly rounded (once, to the target), as .NET 11's
    /// (float)decimal and (double)decimal; null stays null. Element by element.
    /// </summary>
    public static ExprHandle DotNetDecimalToFloat(ExprHandle expr, PlDataType target)
    {
        var h = NativeBindings.pl_expr_dotnet_decimal_to_float(expr, (int)target);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>
    /// A float or double expression as Decimal(<paramref name="precision"/>, <paramref name="scale"/>): .NET 11's
    /// (decimal)x of each value (its exact binary value, rounded half to even where System.Decimal's 28-29 digits end),
    /// rounded half to even at the scale, as Math.Round; null for NaN, an infinity or a value beyond the precision
    /// (where .NET throws); null stays null. Element by element.
    /// </summary>
    public static ExprHandle DotNetFloatToDecimal(ExprHandle expr, int precision, int scale)
    {
        var h = NativeBindings.pl_expr_dotnet_float_to_decimal(expr, precision, scale);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>
    /// A float or double expression as .NET's ToString() of each value (the shortest digits that round-trip, laid out
    /// as .NET does: <c>1E+17</c>, <c>1E-05</c>, <c>-0</c>), written with the culture symbols given.
    /// </summary>
    public static ExprHandle DotNetFloatToString(ExprHandle expr, string negative, string positive, string separator, string nan, string positiveInfinity, string negativeInfinity)
    {
        var h = NativeBindings.pl_expr_dotnet_float_to_string(expr, negative, positive, separator, nan, positiveInfinity, negativeInfinity);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>
    /// .NET's ToString(custom numeric format) of a number: the sections' texts (prefix and suffix of the positive, negative
    /// and zero sections, UTF-8 in <paramref name="texts"/>, six lengths) and seven numbers per section (present, least
    /// integer digits, least and most fraction digits, grouped, scale, has digits), with the culture symbols given.
    /// </summary>
    public static ExprHandle DotNetCustomNumber(ExprHandle expr, byte[] texts, int[] textLengths, int[] numbers, string negative, string separator, string nan,
        string positiveInfinity, string negativeInfinity, string groupSeparator, int[] groupSizes)
    {
        var h = NativeBindings.pl_expr_dotnet_custom_number(expr, texts, textLengths, numbers, negative, separator, nan, positiveInfinity, negativeInfinity,
            groupSeparator, groupSizes, (nuint)groupSizes.Length);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>
    /// .NET's ToString("P&lt;digits&gt;") of a float or double, or of a decimal that is the percentage itself, with the
    /// culture symbols (the percent decimal separator) and percent layout given.
    /// </summary>
    public static ExprHandle DotNetPercentText(ExprHandle expr, int digits, string negative, string separator, string nan, string positiveInfinity,
        string negativeInfinity, string percentSymbol, string groupSeparator, int[] groupSizes, int positivePattern, int negativePattern)
    {
        var h = NativeBindings.pl_expr_dotnet_percent_text(expr, digits, negative, separator, nan, positiveInfinity, negativeInfinity, percentSymbol,
            groupSeparator, groupSizes, (nuint)groupSizes.Length, positivePattern, negativePattern);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>
    /// .NET's ToString("E&lt;precision&gt;") (<paramref name="letter"/> 'E' or 'e') or ("G&lt;precision&gt;") ('G' or 'g';
    /// precision 0 the shortest round-trip form) of a float or double, with the culture symbols given.
    /// </summary>
    public static ExprHandle DotNetFloatScientific(ExprHandle expr, char letter, int precision, string negative, string positive, string separator, string nan,
        string positiveInfinity, string negativeInfinity)
    {
        var h = NativeBindings.pl_expr_dotnet_float_scientific(expr, letter, precision, negative, positive, separator, nan, positiveInfinity, negativeInfinity);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>
    /// .NET's ToString("F&lt;digits&gt;") of a float, double or decimal (<paramref name="groupSeparator"/> null), or
    /// ("N&lt;digits&gt;") with that separator, the group sizes and the negative pattern of the culture.
    /// </summary>
    public static ExprHandle DotNetFixedText(ExprHandle expr, int digits, string negative, string separator, string nan, string positiveInfinity, string negativeInfinity,
        string? groupSeparator, int[] groupSizes, int negativePattern)
    {
        var h = NativeBindings.pl_expr_dotnet_fixed_text(expr, digits, negative, separator, nan, positiveInfinity, negativeInfinity,
            groupSeparator, groupSizes, (nuint)groupSizes.Length, negativePattern);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    /// <summary>
    /// The expression unchanged when every non-null value is one of <paramref name="values"/>; otherwise the query
    /// fails with <paramref name="message"/>, its first "{}" replaced by the offending value.
    /// </summary>
    /// <summary>
    /// .NET's cardinality check of a count expression, element by element: true where the count lies in
    /// [<paramref name="min"/>, <paramref name="max"/>] (no upper bound for null; a null count counts as 0), else the
    /// query fails with the error of the kind (QueryErrorKind's order) and message, which
    /// <see cref="ManagedErrorRelay"/> raises as the .NET exception. No managed callback.
    /// </summary>
    public static ExprHandle DotNetAssertCount(ExprHandle expr, long min, long? max, int tooFewKind, string tooFewMessage, int tooManyKind, string tooManyMessage)
    {
        var h = NativeBindings.pl_expr_dotnet_assert_count(expr, min, max ?? -1, tooFewKind, tooFewMessage, tooManyKind, tooManyMessage);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle RequireListedInts(ExprHandle expr, long[] values, string message)
    {
        var h = NativeBindings.pl_expr_require_listed_ints(expr, values, (nuint)values.Length, message);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle BitLeftShift(ExprHandle expr, int n)
    {
        var h = NativeBindings.pl_expr_bit_shl(expr, n);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle BitRightShift(ExprHandle expr, int n)
    {
        var h = NativeBindings.pl_expr_bit_shr(expr, n);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // Logic
    public static ExprHandle And(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_and, l, r);
    public static ExprHandle Or(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_or, l, r);
    public static ExprHandle Not(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_not, e);
    public static ExprHandle Xor(ExprHandle l, ExprHandle r) => BinaryOp(NativeBindings.pl_expr_xor, l, r);
    // Top-K & Bottom-K
    public static ExprHandle TopK(ExprHandle e, uint k)
    {
        var h = NativeBindings.pl_expr_top_k(e, k);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle BottomK(ExprHandle e, uint k)
    {
        var h = NativeBindings.pl_expr_bottom_k(e, k);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle TopKBy(ExprHandle expr, uint k, ExprHandle[] by, bool[] reverse)
    {
        var byPtrs = HandlesToPtrs(by);

        unsafe
        {
            fixed (bool* descPtr = reverse)
            {
                var h = NativeBindings.pl_expr_top_k_by(
                    expr,
                    k,
                    byPtrs,
                    (UIntPtr)byPtrs.Length,
                    descPtr,
                    (UIntPtr)reverse.Length
                );
                expr.TransferOwnership();
                return ErrorHelper.Check(h);
            }
        }
    }

    public static ExprHandle BottomKBy(ExprHandle expr, uint k, ExprHandle[] by, bool[] reverse)
    {
        var byPtrs = HandlesToPtrs(by);

        unsafe
        {
            fixed (bool* descPtr = reverse)
            {
                var h = NativeBindings.pl_expr_bottom_k_by(
                    expr,
                    k,
                    byPtrs,
                    (UIntPtr)byPtrs.Length,
                    descPtr,
                    (UIntPtr)reverse.Length
                );
                expr.TransferOwnership();
                return ErrorHelper.Check(h);
            }
        }
    }
    public static ExprHandle Coalesce(ExprHandle[] handles)
    {
        if (handles == null || handles.Length == 0)
            throw new ArgumentException("Coalesce requires at least one expression.");

        nint[] ptrs = HandlesToPtrs(handles);

        return NativeBindings.pl_expr_coalesce(ptrs, (nuint)ptrs.Length);
    }
    // Null Handling
    public static ExprHandle FillNull(ExprHandle expr, ExprHandle fillValue)
        => BinaryOp(NativeBindings.pl_expr_fill_null, expr, fillValue);
    public static ExprHandle FillNullWithStrategy(ExprHandle expr, PlFillNullStrategy strategy, uint? limit)
    {
        if (limit.HasValue && strategy != PlFillNullStrategy.Forward && strategy != PlFillNullStrategy.Backward)
        {
            throw new ArgumentException(
                $"Can only specify '{nameof(limit)}' when strategy is set to {nameof(PlFillNullStrategy.Backward)} or {nameof(PlFillNullStrategy.Forward)}.",
                nameof(limit)
            );
        }
        uint vlimit = limit ?? 0;
        var h = NativeBindings.pl_expr_fill_null_with_strategy(expr, strategy, vlimit);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle FillNan(ExprHandle expr, ExprHandle fillValue)
        => BinaryOp(NativeBindings.pl_expr_fill_nan, expr, fillValue);
    public static ExprHandle ClipMin(ExprHandle expr, ExprHandle min)
        => BinaryOp(NativeBindings.pl_expr_clip_min, expr, min);
    public static ExprHandle ClipMax(ExprHandle expr, ExprHandle max)
        => BinaryOp(NativeBindings.pl_expr_clip_max, expr, max);
    public static ExprHandle Clip(ExprHandle expr, ExprHandle min, ExprHandle max)
    {
        var h = NativeBindings.pl_expr_clip(expr, min, max);
        expr.TransferOwnership();
        min.TransferOwnership();
        max.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle Interpolate(ExprHandle expr, PlInterpolationMethod method)
    {
        var h = NativeBindings.pl_expr_interpolate(expr, method);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle InterpolateBy(ExprHandle e, ExprHandle by) => BinaryOp(NativeBindings.pl_expr_interpolate_by, e, by);
    public static ExprHandle IsNull(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_is_null, expr);
    public static ExprHandle IsEmpty(ExprHandle expr, bool ignoreNulls) => UnaryBoolOp(NativeBindings.pl_expr_is_empty, expr, ignoreNulls);
    public static ExprHandle HasNulls(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_has_nulls, expr);
    public static ExprHandle IsNotNull(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_is_not_null, expr);
    public static ExprHandle ExprIsNan(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_is_nan, expr);
    public static ExprHandle ExprIsNotNan(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_is_not_nan, expr);
    public static ExprHandle ExprIsInfinite(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_is_infinite, expr);
    public static ExprHandle ExprIsFinite(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_is_finite, expr);
    public static ExprHandle ExprIsFirstDistinct(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_is_first_distinct, expr);
    public static ExprHandle ExprIsLastDistinct(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_is_last_distinct, expr);
    public static ExprHandle ExprIsClose(ExprHandle expr, ExprHandle other, double absTol, double relTol, bool nansEqual)
    {
        var h = NativeBindings.pl_expr_is_close(expr, other, absTol, relTol, nansEqual);
        expr.TransferOwnership();
        other.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle DropNulls(ExprHandle expr)
        => UnaryOp(NativeBindings.pl_expr_drop_nulls, expr);
    public static ExprHandle DropNans(ExprHandle expr)
        => UnaryOp(NativeBindings.pl_expr_drop_nans, expr);
    public static ExprHandle ExprToPhysical(ExprHandle expr)
        => UnaryOp(NativeBindings.pl_expr_to_physical, expr);
    public static ExprHandle ExprShuffle(ExprHandle expr, ulong? seed)
    {
        ulong seedValue = seed ?? 0UL;
        var h = NativeBindings.pl_expr_shuffle(expr, seed.HasValue, seedValue);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public unsafe static ExprHandle ExprSampleN(ExprHandle expr, ExprHandle n, bool withReplacement, bool? shuffle, ulong? seed)
    {
        ulong seedValue = seed ?? 0UL;
        bool shuffleVal = shuffle ?? false;
        bool* shufflePtr = shuffle.HasValue ? &shuffleVal : null;
        var h = NativeBindings.pl_expr_sample_n(expr, n, withReplacement, shufflePtr, seed.HasValue, seedValue);
        expr.TransferOwnership();
        n.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public unsafe static ExprHandle ExprSampleFrac(ExprHandle expr, ExprHandle frac, bool withReplacement, bool? shuffle, ulong? seed)
    {
        ulong seedValue = seed ?? 0UL;
        bool shuffleVal = shuffle ?? false;
        bool* shufflePtr = shuffle.HasValue ? &shuffleVal : null;
        var h = NativeBindings.pl_expr_sample_frac(expr, frac, withReplacement, shufflePtr, seed.HasValue, seedValue);
        expr.TransferOwnership();
        frac.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprSlice(ExprHandle expr, ExprHandle offset, ExprHandle length)
    {
        var h = NativeBindings.pl_expr_slice(expr, offset, length);
        expr.TransferOwnership();
        offset.TransferOwnership();
        length.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // Unique and Duplicated
    public static ExprHandle ExprIsUnique(ExprHandle expr)
        => UnaryOp(NativeBindings.pl_expr_is_unique, expr);
    public static ExprHandle ExprIsDuplicated(ExprHandle expr)
        => UnaryOp(NativeBindings.pl_expr_is_duplicated, expr);
    public static ExprHandle ExprUnique(ExprHandle expr)
        => UnaryOp(NativeBindings.pl_expr_unique, expr);
    public static ExprHandle ExprUniqueCounts(ExprHandle expr)
        => UnaryOp(NativeBindings.pl_expr_unique_counts, expr);
    public static ExprHandle ExprUniqueStable(ExprHandle expr)
        => UnaryOp(NativeBindings.pl_expr_unique_stable, expr);
    // Math
    public static ExprHandle Pow(ExprHandle b, ExprHandle e) => BinaryOp(NativeBindings.pl_expr_pow, b, e);
    public static ExprHandle Dot(ExprHandle left, ExprHandle right) => BinaryOp(NativeBindings.pl_expr_dot, left, right);
    public static ExprHandle Sqrt(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_sqrt, e);
    public static ExprHandle Cbrt(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_cbrt, e);
    public static ExprHandle Exp(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_exp, e);
    public static ExprHandle Sin(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_sin, e);
    public static ExprHandle Cos(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_cos, e);
    public static ExprHandle Tan(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_tan, e);
    public static ExprHandle Cot(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_cot, e);

    public static ExprHandle ArcSin(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_arcsin, e);
    public static ExprHandle ArcCos(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_arccos, e);
    public static ExprHandle ArcTan(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_arctan, e);
    public static ExprHandle ArcTan2(ExprHandle e, ExprHandle x) => BinaryOp(NativeBindings.pl_expr_arctan2, e, x);
    public static ExprHandle Sinh(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_sinh, e);
    public static ExprHandle Cosh(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_cosh, e);
    public static ExprHandle Tanh(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_tanh, e);

    public static ExprHandle ArcSinh(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_arcsinh, e);
    public static ExprHandle ArcCosh(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_arccosh, e);
    public static ExprHandle ArcTanh(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_arctanh, e);
    public static ExprHandle Degrees(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_degrees, e);
    public static ExprHandle Radians(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_radians, e);
    public static ExprHandle Sign(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_sign, e);
    public static ExprHandle Ceil(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_ceil, e);
    public static ExprHandle Floor(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_floor, e);
    public static ExprHandle Log(ExprHandle expr, ExprHandle baseVal) => BinaryOp(NativeBindings.pl_expr_log, expr, baseVal);
    public static ExprHandle Log1p(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_log1p, e);
    public static ExprHandle Entropy(ExprHandle e, double baseVal, bool normalize)
    {
        var h = NativeBindings.pl_expr_entropy(e, baseVal, normalize);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ValueCounts(ExprHandle e, bool sort, bool parallel, string? name, bool normalize)
    {
        string realName = name ?? (normalize ? "proportion" : "count");
        var h = NativeBindings.pl_expr_value_counts(e, sort, parallel, realName, normalize);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprHash(ExprHandle e, ulong seed, ulong? seed1, ulong? seed2, ulong? seed3)
    {
        ulong seed1k = seed1 ?? seed;
        ulong seed2k = seed2 ?? seed;
        ulong seed3k = seed3 ?? seed;
        var h = NativeBindings.pl_expr_hash(e, seed, seed1k, seed2k, seed3k);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle Round(ExprHandle e, uint decimals, PlRoundMode mode)
    {
        var h = NativeBindings.pl_expr_round(e, decimals, mode);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle RoundSigFigs(ExprHandle e, int digits)
    {
        var h = NativeBindings.pl_expr_round_sig_figs(e, digits);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle Truncate(ExprHandle e, uint decimals)
    {
        var h = NativeBindings.pl_expr_truncate(e, decimals);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    // Statistics
    public static ExprHandle Count(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_count, e);
    public static ExprHandle Std(ExprHandle e, byte ddof)
    {
        var h = NativeBindings.pl_expr_std(e, ddof);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle Var(ExprHandle e, byte ddof)
    {
        var h = NativeBindings.pl_expr_var(e, ddof);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle Median(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_median, e);
    /// <summary>Most frequent value(s). <paramref name="maintainOrder"/> keeps ties in first-appearance order (Polars default: false).</summary>
    public static ExprHandle Mode(ExprHandle e, bool maintainOrder = false) => UnaryOp(h => NativeBindings.pl_expr_mode(h, maintainOrder), e);

    public static ExprHandle Quantile(ExprHandle e, double quantile, PlQuantileMethod method)
    {
        var h = NativeBindings.pl_expr_quantile(e, quantile, method);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // IsBetween
    public static ExprHandle IsBetween(ExprHandle expr, ExprHandle lower, ExprHandle upper, PlClosedInterval closedInterval)
    {
        var h = NativeBindings.pl_expr_is_between(expr, lower, upper, closedInterval);
        expr.TransferOwnership();
        lower.TransferOwnership();
        upper.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public unsafe static ExprHandle ExprIsSorted(ExprHandle expr, bool? descending, bool? nullsLast)
    {
        bool descendingVal = descending ?? false;
        bool* desPtr = descending.HasValue ? &descendingVal : null;

        bool nullsLastVal = nullsLast ?? false;
        bool* nullsPtr = nullsLast.HasValue ? &nullsLastVal : null;

        var h = NativeBindings.pl_expr_is_sorted(expr, desPtr, nullsPtr);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprReshape(ExprHandle expr, ReadOnlySpan<long> dimensions)
    {
        var h = NativeBindings.pl_expr_reshape(expr, dimensions, (nuint)dimensions.Length);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListGet(ExprHandle e, ExprHandle index, bool nullOnOob)
    {
        var h = NativeBindings.pl_expr_list_get(e, index, nullOnOob);
        e.TransferOwnership();
        index.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle Explode(ExprHandle e, bool emptyAsNull, bool keepNulls)
    {
        var h = NativeBindings.pl_expr_explode(e, emptyAsNull, keepNulls);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle Implode(ExprHandle e, bool maintainOrder) => UnaryBoolOp(NativeBindings.pl_expr_implode, e, maintainOrder);

    public static ExprHandle ListJoin(ExprHandle e, string sep, bool ignoreNulls)
    {
        var h = NativeBindings.pl_expr_list_join(e, sep, ignoreNulls);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle ListLen(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_list_len, e);
    /// <summary>A list of key / value structs as a Map (a key repeated: its first position, its last value).</summary>
    public static ExprHandle ListToMap(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_list_to_map, e);
    // --- Map namespace ---
    public static ExprHandle MapEntries(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_map_entries, e);
    public static ExprHandle MapKeys(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_map_keys, e);
    public static ExprHandle MapValues(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_map_values, e);
    public static ExprHandle MapLen(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_map_len, e);
    public static ExprHandle MapContainsKey(ExprHandle e, ExprHandle key) => BinaryOp(NativeBindings.pl_expr_map_contains_key, e, key);
    public static ExprHandle MapGet(ExprHandle e, ExprHandle key) => BinaryOp(NativeBindings.pl_expr_map_get, e, key);
    // --- List Aggs ---
    public static ExprHandle ListSum(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_list_sum, e);
    public static ExprHandle ListMin(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_list_min, e);
    public static ExprHandle ListMax(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_list_max, e);
    public static ExprHandle ListMean(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_list_mean, e);
    public static ExprHandle ListMedian(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_list_median, e);
    public static ExprHandle ListDropNulls(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_list_drop_nulls, e);
    public static ExprHandle ListArgMax(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_list_arg_max, e);
    public static ExprHandle ListArgMin(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_list_arg_min, e);
    public static ExprHandle ListStd(ExprHandle e, byte ddof)
    {
        var h = NativeBindings.pl_expr_list_std(e, ddof);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListVar(ExprHandle e, byte ddof)
    {
        var h = NativeBindings.pl_expr_list_var(e, ddof);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListToArray(ExprHandle e, long width)
    {
        var h = NativeBindings.pl_expr_list_to_array(e, (nuint)width);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListToStruct(ExprHandle e, string[]? fields)
    {
        nuint len = fields == null ? nuint.Zero : (nuint)fields.Length;
        var h = NativeBindings.pl_expr_list_to_struct(e, fields, len);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListGather(ExprHandle listExpr, ExprHandle index, bool nullOnOob)
    {
        var h = NativeBindings.pl_expr_list_gather(listExpr, index, nullOnOob);
        listExpr.TransferOwnership();
        index.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListGatherEvery(ExprHandle listExpr, ExprHandle n, ExprHandle offset)
    {
        var h = NativeBindings.pl_expr_list_gather_every(listExpr, n, offset);
        listExpr.TransferOwnership();
        n.TransferOwnership();
        offset.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListSlice(ExprHandle listExpr, ExprHandle offset, ExprHandle length)
    {
        var h = NativeBindings.pl_expr_list_slice(listExpr, offset, length);
        listExpr.TransferOwnership();
        offset.TransferOwnership();
        length.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListHead(ExprHandle listExpr, ExprHandle n) => BinaryOp(NativeBindings.pl_expr_list_head, listExpr, n);
    public static ExprHandle ListTail(ExprHandle listExpr, ExprHandle n) => BinaryOp(NativeBindings.pl_expr_list_tail, listExpr, n);
    public static ExprHandle ListCountMatches(ExprHandle listExpr, ExprHandle item) => BinaryOp(NativeBindings.pl_expr_list_count_matches, listExpr, item);
    public static ExprHandle ListAgg(ExprHandle listExpr, ExprHandle agg) => BinaryOp(NativeBindings.pl_expr_list_agg, listExpr, agg);
    public static ExprHandle ListEval(ExprHandle listExpr, ExprHandle agg) => BinaryOp(NativeBindings.pl_expr_list_eval, listExpr, agg);
    public static ExprHandle ListShift(ExprHandle listExpr, ExprHandle shift) => BinaryOp(NativeBindings.pl_expr_list_shift, listExpr, shift);
    public static ExprHandle ListDiff(ExprHandle listExpr, long n, PlNullBehavior nullBehavior)
    {
        var h = NativeBindings.pl_expr_list_diff(listExpr, n, nullBehavior);
        listExpr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public unsafe static ExprHandle ListSampleN(
        ExprHandle listExpr,
        ExprHandle n,
        bool withReplacement,
        bool? shuffle,
        ulong? seed)
    {
        bool hasSeed = seed.HasValue;
        ulong seedValue = seed.GetValueOrDefault();

        bool shuffleVal = shuffle ?? false;
        bool* shufflePtr = shuffle.HasValue ? &shuffleVal : null;

        var h = NativeBindings.pl_expr_list_sample(
            listExpr,
            n,
            false,
            withReplacement,
            shufflePtr,
            hasSeed,
            seedValue
        );

        listExpr.TransferOwnership();
        n.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public unsafe static ExprHandle ListSampleFraction(
        ExprHandle listExpr,
        ExprHandle fraction,
        bool withReplacement,
        bool? shuffle,
        ulong? seed)
    {
        bool hasSeed = seed.HasValue;
        ulong seedValue = seed.GetValueOrDefault();

        bool shuffleVal = shuffle ?? false;
        bool* shufflePtr = shuffle.HasValue ? &shuffleVal : null;
        var h = NativeBindings.pl_expr_list_sample(
            listExpr,
            fraction,
            true,
            withReplacement,
            shufflePtr,
            hasSeed,
            seedValue
        );

        listExpr.TransferOwnership();
        fraction.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListSetUnion(ExprHandle expr, ExprHandle other)
    {
        var h = NativeBindings.pl_expr_list_set_operation(expr, other, PlSetOperation.Union);
        expr.TransferOwnership();
        other.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListSetDifference(ExprHandle expr, ExprHandle other)
    {
        var h = NativeBindings.pl_expr_list_set_operation(expr, other, PlSetOperation.Difference);
        expr.TransferOwnership();
        other.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListSetIntersection(ExprHandle expr, ExprHandle other)
    {
        var h = NativeBindings.pl_expr_list_set_operation(expr, other, PlSetOperation.Intersection);
        expr.TransferOwnership();
        other.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ListSetSymmetricDifference(ExprHandle expr, ExprHandle other)
    {
        var h = NativeBindings.pl_expr_list_set_operation(expr, other, PlSetOperation.SymmetricDifference);
        expr.TransferOwnership();
        other.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // --- List Other ---
    public static ExprHandle ListSort(ExprHandle e, bool descending, bool nullsLast, bool maintainOrder)
    {
        var h = NativeBindings.pl_expr_list_sort(e, descending, nullsLast, maintainOrder);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle ListContains(ExprHandle listExpr, ExprHandle itemExpr, bool nullsEqual)
    {
        var h = NativeBindings.pl_expr_list_contains(listExpr, itemExpr, nullsEqual);
        listExpr.TransferOwnership();
        itemExpr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ConcatList(ExprHandle[] exprs)
    {
        var ptrs = HandlesToPtrs(exprs);
        return ErrorHelper.Check(NativeBindings.pl_concat_list(
            ptrs,
            (nuint)exprs.Length
        ));
    }
    // --- Array ---
    public static ExprHandle ConcatArray(ExprHandle[] exprs)
    {
        var ptrs = HandlesToPtrs(exprs);
        return ErrorHelper.Check(NativeBindings.pl_concat_array(
            ptrs,
            (nuint)exprs.Length
        ));
    }
    public static ExprHandle ArraySum(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_array_sum, e);
    public static ExprHandle ArrayMin(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_array_min, e);
    public static ExprHandle ArrayMax(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_array_max, e);
    public static ExprHandle ArrayMean(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_array_mean, e);
    public static ExprHandle ArrayMedian(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_array_median, e);
    public static ExprHandle ArrayLen(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_array_len, e);
    public static ExprHandle ArrayCountMatches(ExprHandle e, ExprHandle item) => BinaryOp(NativeBindings.pl_expr_array_count_matches, e, item);
    public static ExprHandle ArrayShift(ExprHandle e, ExprHandle shift) => BinaryOp(NativeBindings.pl_expr_array_shift, e, shift);
    public static ExprHandle ArrayAgg(ExprHandle e, ExprHandle agg) => BinaryOp(NativeBindings.pl_expr_array_agg, e, agg);
    public static ExprHandle ArrayStd(ExprHandle e, byte ddof)
    {
        var h = NativeBindings.pl_expr_array_std(e, ddof);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArrayVar(ExprHandle e, byte ddof)
    {
        var h = NativeBindings.pl_expr_array_var(e, ddof);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArrayJoin(ExprHandle e, string sep, bool ignoreNulls)
    {
        var h = NativeBindings.pl_expr_array_join(e, sep, ignoreNulls);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArrayContains(ExprHandle expr, ExprHandle item, bool nullsEqual)
    {
        var h = NativeBindings.pl_expr_array_contains(expr, item, nullsEqual);
        expr.TransferOwnership();
        item.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArraySort(ExprHandle e, bool descending, bool nullsLast, bool maintainOrder)
    {
        var h = NativeBindings.pl_expr_array_sort(e, descending, nullsLast, maintainOrder);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArrayGet(ExprHandle expr, ExprHandle index, bool nullOnOob)
    {
        var h = NativeBindings.pl_expr_array_get(expr, index, nullOnOob);
        expr.TransferOwnership();
        index.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArrayArgMin(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_array_arg_min, e);
    public static ExprHandle ArrayArgMax(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_array_arg_max, e);
    public static ExprHandle ArrayExplode(ExprHandle e, bool emptyAsNull, bool keepNulls)
    {
        var h = NativeBindings.pl_expr_array_explode(e, emptyAsNull, keepNulls);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArrayHead(ExprHandle expr, ExprHandle num, bool asArray)
    {
        var h = NativeBindings.pl_expr_array_head(expr, num, asArray);
        expr.TransferOwnership();
        num.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArrayTail(ExprHandle expr, ExprHandle num, bool asArray)
    {
        var h = NativeBindings.pl_expr_array_tail(expr, num, asArray);
        expr.TransferOwnership();
        num.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArrayEval(ExprHandle expr, ExprHandle other, bool asList)
    {
        var h = NativeBindings.pl_expr_array_eval(expr, other, asList);
        expr.TransferOwnership();
        other.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArraySlice(ExprHandle expr, ExprHandle offset, ExprHandle length, bool asList)
    {
        var h = NativeBindings.pl_expr_array_slice(expr, offset, length, asList);
        expr.TransferOwnership();
        offset.TransferOwnership();
        length.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle ArrayToList(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_array_to_list, e);
    public static ExprHandle ArrayToStruct(ExprHandle e, string[]? fieldNames)
    {
        nuint len = fieldNames == null ? nuint.Zero : (nuint)fieldNames.Length;
        var h = NativeBindings.pl_expr_array_to_struct(e, fieldNames, len);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // --- Struct ---
    public static ExprHandle AsStruct(ExprHandle[] exprs)
    {
        var raw = HandlesToPtrs(exprs);
        return ErrorHelper.Check(NativeBindings.pl_expr_as_struct(raw, (UIntPtr)raw.Length));
    }

    public static ExprHandle StructFieldByName(ExprHandle e, string[] name)
    {
        var h = NativeBindings.pl_expr_struct_field_by_names(e, name, (nuint)name.Length);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle StructFieldByIndex(ExprHandle e, long index)
    {
        var h = NativeBindings.pl_expr_struct_field_by_index(e, index);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle StructRenameFields(ExprHandle e, string[] names)
    {
        var h = NativeBindings.pl_expr_struct_rename_fields(e, names, (UIntPtr)names.Length);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle StructDrop(ExprHandle e, string[] names, bool strict)
    {
        var h = NativeBindings.pl_expr_struct_drop(e, names, (nuint)names.Length, strict);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle StructJsonEncode(ExprHandle e)
    {
        var h = NativeBindings.pl_expr_struct_json_encode(e);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle StructWithFields(ExprHandle e, ExprHandle[] fields)
    {
        var ptrs = HandlesToPtrs(fields);
        var h = NativeBindings.pl_expr_struct_with_fields(e, ptrs, (nuint)ptrs.Length);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    // Naming
    public static ExprHandle NameKeep(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_name_keep, e);
    public static ExprHandle NameToUpperCase(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_name_to_uppercase, e);
    public static ExprHandle NameToLowerCase(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_name_to_lowercase, e);
    public static ExprHandle NameReplace(ExprHandle e, string pattern, string value, bool literal)
    {
        var h = NativeBindings.pl_expr_name_replace(e, pattern, value, literal);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle Prefix(ExprHandle e, string p)
    {
        var h = NativeBindings.pl_expr_prefix(e, p);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle Suffix(ExprHandle e, string s)
    {
        var h = NativeBindings.pl_expr_suffix(e, s);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle FieldPrefix(ExprHandle e, string p)
    {
        var h = NativeBindings.pl_expr_name_prefix_fields(e, p);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle FieldSuffix(ExprHandle e, string s)
    {
        var h = NativeBindings.pl_expr_name_suffix_fields(e, s);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    private static readonly NativeBindings.FreeStringCallback _freeStringCb = Marshal.FreeCoTaskMem;
    private static readonly NativeBindings.FreeHandleCallback _freeHandleCb = FreeGcHandle;

    private static void FreeGcHandle(IntPtr gcHandlePtr)
    {
        if (gcHandlePtr != IntPtr.Zero)
        {
            var handle = GCHandle.FromIntPtr(gcHandlePtr);
            if (handle.IsAllocated) handle.Free();
        }
    }
    private delegate ExprHandle NativeMapFunc(
        ExprHandle expr,
        NativeBindings.MapStringCallback callback,
        NativeBindings.FreeStringCallback freeStringCb,
        IntPtr gcHandlePtr,
        NativeBindings.FreeHandleCallback freeHandleCb);

    private static ExprHandle MapWithCallback(
        ExprHandle expr,
        Func<string, string> function,
        NativeMapFunc nativeCall)
    {
        NativeBindings.MapStringCallback callbackDelegate = ptr =>
        {
            try
            {
                string name = Marshal.PtrToStringUTF8(ptr) ?? string.Empty;

                string result = function(name);

                return Marshal.StringToCoTaskMemUTF8(result ?? string.Empty);
            }
            catch (Exception)
            {
                return IntPtr.Zero;
            }
        };

        var gcHandle = GCHandle.Alloc(callbackDelegate);
        IntPtr gcHandlePtr = GCHandle.ToIntPtr(gcHandle);

        var h = nativeCall(
            expr,
            callbackDelegate,
            _freeStringCb,
            gcHandlePtr,
            _freeHandleCb
        );

        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle MapName(ExprHandle expr, Func<string, string> function) => MapWithCallback(expr, function, NativeBindings.pl_expr_name_map);

    public static ExprHandle StructMapFields(ExprHandle expr, Func<string, string> function) => MapWithCallback(expr, function, NativeBindings.pl_expr_name_map_fields);

    // Window
    public static ExprHandle Over(
        ExprHandle expr,
        ExprHandle[] partitionBy,
        ExprHandle[] orderBy,
        bool descending,
        bool nullsLast,
        bool multithreaded,
        bool maintainOrder,
        PlWindowMapping mappingCode)
    {
        var rawPartition = HandlesToPtrs(partitionBy);
        var rawOrderBy = HandlesToPtrs(orderBy);

        var pPtrs = rawPartition.Length == 0 ? null : rawPartition;
        var oPtrs = rawOrderBy.Length == 0 ? null : rawOrderBy;

        var h = NativeBindings.pl_expr_over_with_options(
            expr,
            pPtrs!, (nuint)rawPartition.Length,
            oPtrs!, (nuint)rawOrderBy.Length,
            descending,
            nullsLast,
            multithreaded,
            maintainOrder,
            mappingCode
        );
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprRolling(
        ExprHandle expr,
        ExprHandle indexColumn,
        string period,
        string offset,
        PlClosedInterval closed)
    {
        var h = NativeBindings.pl_expr_rolling(
            expr,
            indexColumn,
            period,
            offset,
            closed
        );
        expr.TransferOwnership();
        indexColumn.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    // Expr Length
    public static ExprHandle ExprLen(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_len, e);
    public static ExprHandle Len() => NativeBindings.pl_len();
    // expr clone

    public static ExprHandle CloneExpr(ExprHandle expr)
        => ErrorHelper.Check(NativeBindings.pl_expr_clone(expr));
    public static ExprHandle Rechunk(ExprHandle e) => UnaryOp(NativeBindings.pl_expr_len, e);
    public static ExprHandle ExprCast(ExprHandle expr, DataTypeExprHandle dexpr, bool strict, bool wrapNumerical)
    {
        var h = NativeBindings.pl_expr_cast(expr, dexpr, strict, wrapNumerical);
        expr.TransferOwnership();
        dexpr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // Shift
    public static ExprHandle Shift(ExprHandle e, ExprHandle n)
    {
        var h = NativeBindings.pl_expr_shift(e, n);
        e.TransferOwnership();
        n.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    // Diff
    public static ExprHandle Diff(ExprHandle e, ExprHandle n, PlNullBehavior nullBehavior)
    {
        var h = NativeBindings.pl_expr_diff(e, n, nullBehavior);
        e.TransferOwnership();
        n.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle RollingMean(ExprHandle e, string w, int minPeriods, double[]? weights, bool center) => RollingOp(NativeBindings.pl_expr_rolling_mean, e, w, minPeriods, weights, center);
    public static ExprHandle RollingMax(ExprHandle e, string w, int minPeriods, double[]? weights, bool center) => RollingOp(NativeBindings.pl_expr_rolling_max, e, w, minPeriods, weights, center);
    public static ExprHandle RollingMin(ExprHandle e, string w, int minPeriods, double[]? weights, bool center) => RollingOp(NativeBindings.pl_expr_rolling_min, e, w, minPeriods, weights, center);
    public static ExprHandle RollingSum(ExprHandle e, string w, int minPeriods, double[]? weights, bool center) => RollingOp(NativeBindings.pl_expr_rolling_sum, e, w, minPeriods, weights, center);
    public static ExprHandle RollingStd(ExprHandle e, string w, int minPeriods, double[]? weights, bool center) => RollingOp(NativeBindings.pl_expr_rolling_std, e, w, minPeriods, weights, center);
    public static ExprHandle RollingVar(ExprHandle e, string w, int minPeriods, double[]? weights, bool center, byte ddof)
    {
        UIntPtr len = weights != null ? (UIntPtr)weights.Length : UIntPtr.Zero;
        var h = NativeBindings.pl_expr_rolling_var(e, w, (UIntPtr)minPeriods, weights, len, center, ddof);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static ExprHandle RollingMedian(ExprHandle e, string w, int minPeriods, double[]? weights, bool center) => RollingOp(NativeBindings.pl_expr_rolling_median, e, w, minPeriods, weights, center);
    public static ExprHandle RollingSkew(ExprHandle e, string w, int minPeriods, double[]? weights, bool center, bool bias)
    {
        UIntPtr len = weights != null ? (UIntPtr)weights.Length : UIntPtr.Zero;
        var h = NativeBindings.pl_expr_rolling_skew(e, w, (UIntPtr)minPeriods, weights, len, center, bias);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle RollingKurtosis(ExprHandle e, string w, int minPeriods, double[]? weights, bool center, bool fisher, bool bias)
    {
        UIntPtr len = weights != null ? (UIntPtr)weights.Length : UIntPtr.Zero;
        var h = NativeBindings.pl_expr_rolling_kurtosis(e, w, (UIntPtr)minPeriods, weights, len, center, fisher, bias);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public unsafe static ExprHandle RollingRank(ExprHandle e, string w, int minPeriods, PlRollingRankMethod method, ulong? seed, double[]? weights, bool center)
    {
        ulong seedValue = seed.GetValueOrDefault();
        ulong* pSeed = seed.HasValue ? &seedValue : null;
        UIntPtr len = weights != null ? (UIntPtr)weights.Length : UIntPtr.Zero;
        var h = NativeBindings.pl_expr_rolling_rank(e, w, (UIntPtr)minPeriods, method, pSeed, weights, len, center);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle RollingQuantile(ExprHandle e, double quantile, PlQuantileMethod method, string w, int minPeriods, double[]? weights, bool center)
    {
        UIntPtr len = weights != null ? (UIntPtr)weights.Length : UIntPtr.Zero;
        var h = NativeBindings.pl_expr_rolling_quantile(e, quantile, method, w, (UIntPtr)minPeriods, weights, len, center);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle RollingMeanBy(ExprHandle e, string w, int minPeriods, ExprHandle by, PlClosedInterval closed) => RollingByOp(NativeBindings.pl_expr_rolling_mean_by, e, w, minPeriods, by, closed);
    public static ExprHandle RollingSumBy(ExprHandle e, string w, int minPeriods, ExprHandle by, PlClosedInterval closed) => RollingByOp(NativeBindings.pl_expr_rolling_sum_by, e, w, minPeriods, by, closed);
    public static ExprHandle RollingMinBy(ExprHandle e, string w, int minPeriods, ExprHandle by, PlClosedInterval closed) => RollingByOp(NativeBindings.pl_expr_rolling_min_by, e, w, minPeriods, by, closed);
    public static ExprHandle RollingMaxBy(ExprHandle e, string w, int minPeriods, ExprHandle by, PlClosedInterval closed) => RollingByOp(NativeBindings.pl_expr_rolling_max_by, e, w, minPeriods, by, closed);
    public static ExprHandle RollingStdBy(ExprHandle e, string w, int minPeriods, ExprHandle by, PlClosedInterval closed) => RollingByOp(NativeBindings.pl_expr_rolling_std_by, e, w, minPeriods, by, closed);
    public static ExprHandle RollingVarBy(ExprHandle e, string w, int minPeriods, ExprHandle by, PlClosedInterval closed, byte ddof)
    {
        var h = NativeBindings.pl_expr_rolling_var_by(e, w, (UIntPtr)minPeriods, by, closed, ddof);
        e.TransferOwnership();
        by.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle RollingMedianBy(ExprHandle e, string w, int minPeriods, ExprHandle by, PlClosedInterval closed) => RollingByOp(NativeBindings.pl_expr_rolling_median_by, e, w, minPeriods, by, closed);
    public static unsafe ExprHandle RollingRankBy(
        ExprHandle e,
        string windowSize,
        ExprHandle by,
        PlRollingRankMethod method,
        ulong? seed,
        int minPeriods,
        PlClosedInterval closed)
    {
        ulong seedValue = seed.GetValueOrDefault();
        ulong* pSeed = seed.HasValue ? &seedValue : null;

        var h = NativeBindings.pl_expr_rolling_rank_by(
            e,
            method,
            pSeed,
            windowSize,
            (UIntPtr)minPeriods,
            by,
            closed
        );
        e.TransferOwnership();
        by.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle RollingQuantileBy(ExprHandle e, double quantile, PlQuantileMethod method, string w, int minPeriods, ExprHandle by, PlClosedInterval closed)
    {
        var h = NativeBindings.pl_expr_rolling_quantile_by(e, quantile, method, w, (UIntPtr)minPeriods, by, closed);
        e.TransferOwnership();
        by.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle IfElse(ExprHandle pred, ExprHandle ifTrue, ExprHandle ifFalse)
    {
        var h = NativeBindings.pl_expr_ternary(pred, ifTrue, ifFalse);

        pred.TransferOwnership();
        ifTrue.TransferOwnership();
        ifFalse.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExtendConstant(ExprHandle e, ExprHandle value, ExprHandle n)
    {
        var h = NativeBindings.pl_expr_extend_constant(e, value, n);

        e.TransferOwnership();
        value.TransferOwnership();
        n.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static ExprHandle Append(ExprHandle e, ExprHandle other, bool upcast)
    {
        var h = NativeBindings.pl_expr_append(e, other, upcast);
        e.TransferOwnership();
        other.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle SqlExpr(string sql)
        => ErrorHelper.Check(NativeBindings.pl_expr_sql(sql));
    /// <summary>Gathers values by index. Out-of-bounds indices raise unless <paramref name="nullOnOob"/> is set (Polars default: false).</summary>
    public static ExprHandle Gather(ExprHandle expr, ExprHandle idx, bool nullOnOob = false)
        => BinaryOp((e, i) => NativeBindings.pl_expr_gather(e, i, nullOnOob), expr, idx);
    public static ExprHandle GatherEvery(ExprHandle expr, nuint n, nuint offset)
    {
        var h = NativeBindings.pl_expr_gather_every(expr, n, offset);
        expr.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static ExprHandle Get(ExprHandle expr, ExprHandle idx, bool nullOnOob)
    {
        var h = NativeBindings.pl_expr_get(expr, idx, nullOnOob);
        expr.TransferOwnership();
        idx.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static unsafe ExprHandle Sort(
        ExprHandle expr,
        bool descending,
        bool nullsLast,
        bool multithreaded,
        bool maintainOrder,
        uint? limit)
    {
        if (expr.IsInvalid) throw new ArgumentException("Expr handle is invalid");

        uint localLimit = limit.GetValueOrDefault();
        uint* limitPtr = limit.HasValue ? &localLimit : null;

        var h = NativeBindings.pl_expr_sort(
            expr,
            descending,
            nullsLast,
            multithreaded,
            maintainOrder,
            limitPtr
        );
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle SortBy(
        ExprHandle expr,
        ExprHandle[] by,
        bool[]? descending,
        bool[]? nullsLast,
        bool multithreaded,
        bool maintainOrder
    )
    {
        if (by == null || by.Length == 0)
        {
            throw new ArgumentException("The 'by' expressions array cannot be null or empty.", nameof(by));
        }

        if (descending != null && descending.Length > 1 && descending.Length != by.Length)
        {
            throw new ArgumentException(
                $"Length of '{nameof(descending)}' ({descending.Length}) must match the number of 'by' expressions ({by.Length}) or be a single element.",
                nameof(descending));
        }

        if (nullsLast != null && nullsLast.Length > 1 && nullsLast.Length != by.Length)
        {
            throw new ArgumentException(
                $"Length of '{nameof(nullsLast)}' ({nullsLast.Length}) must match the number of 'by' expressions ({by.Length}) or be a single element.",
                nameof(nullsLast));
        }

        nint[] byPtrs = HandlesToPtrs(by);
        nuint byLen = (nuint)byPtrs.Length;

        ReadOnlySpan<byte> descSpan = descending != null
            ? MemoryMarshal.Cast<bool, byte>(descending)
            : default;
        nuint descLen = (nuint)descSpan.Length;

        ReadOnlySpan<byte> nullsSpan = nullsLast != null
            ? MemoryMarshal.Cast<bool, byte>(nullsLast)
            : default;
        nuint nullsLen = (nuint)nullsSpan.Length;

        var resultHandle = NativeBindings.pl_expr_sort_by(
            expr,
            byPtrs,
            byLen,
            descSpan,
            descLen,
            nullsSpan,
            nullsLen,
            multithreaded,
            maintainOrder
        );
        expr.TransferOwnership();
        return ErrorHelper.Check(resultHandle);
    }
    public static ExprHandle ArgUnique(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_arg_unique, expr);
    public static ExprHandle ArgMax(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_arg_max, expr);
    public static ExprHandle ArgMin(ExprHandle expr) => UnaryOp(NativeBindings.pl_expr_arg_min, expr);
    public static ExprHandle ArgSort(ExprHandle expr, bool descending, bool nullsLast)
    {
        var h = NativeBindings.pl_expr_arg_sort(expr, descending, nullsLast);
        expr.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static ExprHandle ArgSortBy(
        ExprHandle[] exprs,
        bool[]? descending,
        bool[]? nullsLast,
        bool multithreaded,
        bool maintainOrder)
    {
        if (exprs == null || exprs.Length == 0)
        {
            throw new ArgumentException("Expressions array cannot be null or empty.", nameof(exprs));
        }

        if (descending != null && descending.Length != exprs.Length)
        {
            throw new ArgumentException(
                $"Length of '{nameof(descending)}' ({descending.Length}) must match the number of expressions ({exprs.Length}).",
                nameof(descending));
        }

        if (nullsLast != null && nullsLast.Length != exprs.Length)
        {
            throw new ArgumentException(
                $"Length of '{nameof(nullsLast)}' ({nullsLast.Length}) must match the number of expressions ({exprs.Length}).",
                nameof(nullsLast));
        }
        nint[] ptrs = HandlesToPtrs(exprs);
        nuint len = (nuint)ptrs.Length;

        ReadOnlySpan<byte> descSpan = descending != null
            ? MemoryMarshal.Cast<bool, byte>(descending)
            : default;

        ReadOnlySpan<byte> nullsSpan = nullsLast != null
            ? MemoryMarshal.Cast<bool, byte>(nullsLast)
            : default;

        var resultHandle = NativeBindings.pl_expr_arg_sort_by(
            ptrs,
            len,
            descSpan,
            nullsSpan,
            multithreaded,
            maintainOrder
        );

        return ErrorHelper.Check(resultHandle);
    }
    public static ExprHandle ArgWhere(ExprHandle condition) => UnaryOp(NativeBindings.pl_expr_arg_where, condition);
    public static ExprHandle IndexOf(ExprHandle expr, ExprHandle element)
        => BinaryOp(NativeBindings.pl_expr_index_of, expr, element);
    public static ExprHandle SearchSorted(ExprHandle expr, ExprHandle element, PlSearchSortedSide side, bool descending)
    {
        var h = NativeBindings.pl_expr_search_sorted(expr, element, side, descending);
        expr.TransferOwnership();
        element.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ConcatExprs(ExprHandle[] exprs, bool rechunk)
    {
        var ptrs = HandlesToPtrs(exprs);
        return ErrorHelper.Check(NativeBindings.pl_concat_expr(
            ptrs, (UIntPtr)exprs.Length,
            rechunk
        ));
    }
    public static SelectorHandle ToSelector(ExprHandle e)
    {
        var h = NativeBindings.pl_expr_try_into_selector(e);
        e.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static string ExprToString(ExprHandle e)
    {
        int status = NativeBindings.pl_expr_to_string(e, out IntPtr ptr, out nuint len);
        ErrorHelper.CheckStatus(status);
        return ErrorHelper.CheckUtf8String(ptr, len);
    }
    public static string FormatTree(ExprHandle expr, bool displayAsDot, SchemaHandle? schema)
    {
        using var schemaLock = new SafeHandleLock<SchemaHandle>(
            schema != null ? [schema] : null
        );
        IntPtr schemaPtr = schema != null ? schemaLock.Pointers[0] : IntPtr.Zero;
        int status = NativeBindings.pl_expr_meta_into_tree_formatter(expr, displayAsDot, schemaPtr, out IntPtr ptr, out nuint len);
        ErrorHelper.CheckStatus(status);

        return ErrorHelper.CheckUtf8String(ptr, len);
    }
    public static ExprHandle[] Pop(ExprHandle handle)
    {
        IntPtr rawPtr = handle.TransferOwnership();

        int status = NativeBindings.pl_expr_meta_pop(rawPtr, out IntPtr ptrs, out nuint len);
        ErrorHelper.CheckStatus(status);

        if (ptrs == IntPtr.Zero || len == 0) return [];

        try
        {
            var handles = new ExprHandle[(int)len];
            for (int i = 0; i < (int)len; i++)
            {
                IntPtr p = Marshal.ReadIntPtr(ptrs, i * IntPtr.Size);
                handles[i] = new ExprHandle(p);
            }
            return handles;
        }
        finally
        {
            NativeBindings.pl_free_ptr_array(ptrs, len);
        }
    }
    public static string? ExprGetOutputName(ExprHandle expr)
    {
        int status = NativeBindings.pl_expr_get_output_name(expr, out IntPtr strPtr);

        if (status != 0 || strPtr == IntPtr.Zero)
        {
            ErrorHelper.CheckStatus(status);
            return null;
        }

        try
        {
            return Marshal.PtrToStringUTF8(strPtr);
        }
        finally
        {
            NativeBindings.pl_free_string(strPtr);
        }
    }
    public static ExprHandle IntRange(ExprHandle start, ExprHandle end, long step, DataTypeExprHandle dtypeExpr)
    {
        var h = NativeBindings.pl_expr_int_range(start, end, step, dtypeExpr);
        start.TransferOwnership();
        end.TransferOwnership();
        dtypeExpr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle IntRanges(ExprHandle start, ExprHandle end, ExprHandle step, DataTypeExprHandle dtypeExpr)
    {
        var h = NativeBindings.pl_expr_int_ranges(start, end, step, dtypeExpr);
        start.TransferOwnership();
        end.TransferOwnership();
        step.TransferOwnership();
        dtypeExpr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle DateRange(ExprHandle? start, ExprHandle? end, string? interval, ExprHandle? numSamples, PlClosedInterval closedWindow)
    {
        IntPtr startHandle = start?.TransferOwnership() ?? IntPtr.Zero;
        IntPtr endHandle = end?.TransferOwnership() ?? IntPtr.Zero;
        IntPtr numSamplesHandle = numSamples?.TransferOwnership() ?? IntPtr.Zero;
        var h = NativeBindings.pl_expr_date_range(startHandle, endHandle, interval, numSamplesHandle, closedWindow);
        return ErrorHelper.Check(h);
    }
    public static ExprHandle DateRanges(ExprHandle? start, ExprHandle? end, string? interval, ExprHandle? numSamples, PlClosedInterval closedWindow)
    {
        IntPtr startHandle = start?.TransferOwnership() ?? IntPtr.Zero;
        IntPtr endHandle = end?.TransferOwnership() ?? IntPtr.Zero;
        IntPtr numSamplesHandle = numSamples?.TransferOwnership() ?? IntPtr.Zero;
        var h = NativeBindings.pl_expr_date_ranges(startHandle, endHandle, interval, numSamplesHandle, closedWindow);
        return ErrorHelper.Check(h);
    }
    public static ExprHandle DatetimeRange(
        ExprHandle? start,
        ExprHandle? end,
        string? interval,
        ExprHandle? numSamples,
        PlClosedInterval closedWindow,
        PlTimeUnit unit,
        string? timeZone)
    {
        IntPtr startHandle = start?.TransferOwnership() ?? IntPtr.Zero;
        IntPtr endHandle = end?.TransferOwnership() ?? IntPtr.Zero;
        IntPtr numSamplesHandle = numSamples?.TransferOwnership() ?? IntPtr.Zero;
        var h = NativeBindings.pl_expr_datetime_range(startHandle, endHandle, interval, numSamplesHandle, closedWindow, unit, timeZone);
        return ErrorHelper.Check(h);
    }
    public static ExprHandle DatetimeRanges(
        ExprHandle? start,
        ExprHandle? end,
        string? interval,
        ExprHandle? numSamples,
        PlClosedInterval closedWindow,
        PlTimeUnit unit,
        string? timeZone)
    {
        IntPtr startHandle = start?.TransferOwnership() ?? IntPtr.Zero;
        IntPtr endHandle = end?.TransferOwnership() ?? IntPtr.Zero;
        IntPtr numSamplesHandle = numSamples?.TransferOwnership() ?? IntPtr.Zero;
        var h = NativeBindings.pl_expr_datetime_ranges(startHandle, endHandle, interval, numSamplesHandle, closedWindow, unit, timeZone);
        return ErrorHelper.Check(h);
    }
    public static ExprHandle TimeRange(ExprHandle start, ExprHandle end, string? interval, PlClosedInterval closedWindow)
    {
        var h = NativeBindings.pl_expr_time_range(start, end, interval, closedWindow);
        start.TransferOwnership();
        end.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle TimeRanges(ExprHandle start, ExprHandle end, string? interval, PlClosedInterval closedWindow)
    {
        var h = NativeBindings.pl_expr_time_ranges(start, end, interval, closedWindow);
        start.TransferOwnership();
        end.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle LinearSpace(
        ExprHandle start,
        ExprHandle end,
        ExprHandle numSamples,
        PlClosedInterval closedInterval)
    {
        var h = NativeBindings.pl_expr_linear_space(start, end, numSamples, closedInterval);
        start.TransferOwnership();
        end.TransferOwnership();
        numSamples.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle LinearSpaces(
        ExprHandle start,
        ExprHandle end,
        ExprHandle numSamples,
        PlClosedInterval closedInterval,
        bool asArray)
    {
        var h = NativeBindings.pl_expr_linear_spaces(start, end, numSamples, closedInterval, asArray);
        start.TransferOwnership();
        end.TransferOwnership();
        numSamples.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static bool IsColumn(ExprHandle expr)
    {
        int code = NativeBindings.pl_expr_meta_is_column(expr, out bool result);
        ErrorHelper.CheckStatus(code);
        return result;
    }
    public static bool IsColumnSelection(ExprHandle expr, bool allowAliasing)
    {
        int code = NativeBindings.pl_expr_meta_is_column_selection(expr, allowAliasing, out bool result);
        ErrorHelper.CheckStatus(code);
        return result;
    }
    public static bool IsLiteral(ExprHandle expr, bool allowAliasing)
    {
        int code = NativeBindings.pl_expr_meta_is_literal(expr, allowAliasing, out bool result);
        ErrorHelper.CheckStatus(code);
        return result;
    }
    public static bool IsRegexProjection(ExprHandle expr)
    {
        int code = NativeBindings.pl_expr_meta_is_regex_projection(expr, out bool result);
        ErrorHelper.CheckStatus(code);
        return result;
    }
    public static bool HasMultipleOutputs(ExprHandle expr)
    {
        int code = NativeBindings.pl_expr_meta_has_multiple_outputs(expr, out bool result);
        ErrorHelper.CheckStatus(code);
        return result;
    }
    public static string[] RootNames(ExprHandle expr)
    {
        int status = NativeBindings.pl_expr_meta_root_names(expr, out IntPtr ptr);
        ErrorHelper.CheckStatus(status);

        if (ptr == IntPtr.Zero) return [];

        try
        {
            unsafe
            {
                byte* p = (byte*)ptr;

                int len = 0;
                while (p[len] != 0) len++;

                if (len == 0) return [];

                var span = new ReadOnlySpan<byte>(p, len);

                int count = 1;
                foreach (byte b in span)
                {
                    if (b == 0x1F) count++;
                }

                string[] result = new string[count];

                int arrayIndex = 0;
                int sliceStart = 0;
                for (int i = 0; i <= span.Length; i++)
                {
                    if (i == span.Length || span[i] == 0x1F)
                    {
                        var slice = span[sliceStart..i];

                        result[arrayIndex++] = System.Text.Encoding.UTF8.GetString(slice);

                        sliceStart = i + 1;
                    }
                }

                return result;
            }
        }
        finally
        {
            NativeBindings.pl_free_string(ptr);
        }
    }
    public static bool ExprEquals(ExprHandle expr, ExprHandle other)
    {
        int status = NativeBindings.pl_expr_meta_eq(expr, other, out bool result);
        ErrorHelper.CheckStatus(status);
        return result;
    }
    public static ExprHandle ExprAllHorizontal(ExprHandle[] exprs)
    {
        var ptrs = HandlesToPtrs(exprs);
        var h = NativeBindings.pl_expr_all_horizontal(ptrs, (nuint)ptrs.Length);
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprAnyHorizontal(ExprHandle[] exprs)
    {
        var ptrs = HandlesToPtrs(exprs);
        var h = NativeBindings.pl_expr_any_horizontal(ptrs, (nuint)ptrs.Length);
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprMaxHorizontal(ExprHandle[] exprs)
    {
        var ptrs = HandlesToPtrs(exprs);
        var h = NativeBindings.pl_expr_max_horizontal(ptrs, (nuint)ptrs.Length);
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprMinHorizontal(ExprHandle[] exprs)
    {
        var ptrs = HandlesToPtrs(exprs);
        var h = NativeBindings.pl_expr_min_horizontal(ptrs, (nuint)ptrs.Length);
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprSumHorizontal(ExprHandle[] exprs, bool ignoreNulls)
    {
        var ptrs = HandlesToPtrs(exprs);
        var h = NativeBindings.pl_expr_sum_horizontal(ptrs, (nuint)ptrs.Length, ignoreNulls);
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprMeanHorizontal(ExprHandle[] exprs, bool ignoreNulls)
    {
        var ptrs = HandlesToPtrs(exprs);
        var h = NativeBindings.pl_expr_mean_horizontal(ptrs, (nuint)ptrs.Length, ignoreNulls);
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprSetSorted(ExprHandle expr, bool descending, bool nullsLast)
    {
        var h = NativeBindings.pl_expr_set_sorted_flag(expr, descending, nullsLast);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprReplace(ExprHandle expr, ExprHandle old, ExprHandle newExpr)
    {
        var h = NativeBindings.pl_expr_replace(expr, old, newExpr);
        expr.TransferOwnership();
        old.TransferOwnership();
        newExpr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprReplaceStrict(ExprHandle expr, ExprHandle old, ExprHandle newExpr, ExprHandle? defaultExpr, DataTypeExprHandle? dtype)
    {
        nint defaultPtr = defaultExpr?.TransferOwnership() ?? nint.Zero;
        nint dtypePtr = dtype?.TransferOwnership() ?? nint.Zero;
        var h = NativeBindings.pl_expr_replace_strict(expr, old, newExpr, defaultPtr, dtypePtr);
        expr.TransferOwnership();
        old.TransferOwnership();
        newExpr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprHist(ExprHandle expr, ExprHandle? bins, int? binCount, bool includeCategory, bool includeBreakPoint)
    {
        bool hasBinCount = binCount.HasValue;
        nuint realBinCount = (nuint)(binCount ?? 0);
        nint binsPtr = bins?.TransferOwnership() ?? nint.Zero;
        var h = NativeBindings.pl_expr_hist(expr, binsPtr, hasBinCount, realBinCount, includeCategory, includeBreakPoint);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprInspect(ExprHandle expr, string format)
    {
        var h = NativeBindings.pl_expr_inspect(expr, format);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprReinterpret(ExprHandle expr, bool signed)
        => ExprReinterpretInternal(expr, signed, nint.Zero);

    public static ExprHandle ExprReinterpret(ExprHandle expr, DataTypeHandle dtype)
        => ExprReinterpretInternal(expr, false, dtype.DangerousGetHandle());

    private static ExprHandle ExprReinterpretInternal(ExprHandle expr, bool signed, nint dtypeHandle)
    {
        var h = NativeBindings.pl_expr_reinterpret(expr, signed, dtypeHandle);
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle ExprRepeat(ExprHandle value, ExprHandle n)
        => BinaryOp(NativeBindings.pl_expr_repeat, value, n);
    public static ExprHandle ExprRepeatBy(ExprHandle expr, ExprHandle by)
        => BinaryOp(NativeBindings.pl_expr_repeat_by, expr, by);
    public static ExprHandle Cov(ExprHandle a, ExprHandle b, byte ddof)
    {
        var h = NativeBindings.pl_expr_cov(a, b, ddof);
        a.TransferOwnership();
        b.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle PearsonCorr(ExprHandle a, ExprHandle b)
        => BinaryOp(NativeBindings.pl_expr_pearson_corr, a, b);
    public static ExprHandle SpearmanRankCorr(ExprHandle a, ExprHandle b, bool propagateNans)
    {
        var h = NativeBindings.pl_expr_spearman_rank_corr(a, b, propagateNans);
        a.TransferOwnership();
        b.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle RollingCorr(ExprHandle x, ExprHandle y, uint windowSize, uint minSamples)
    {
        var h = NativeBindings.pl_expr_rolling_corr(x, y, windowSize, minSamples, 1);
        x.TransferOwnership();
        y.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static ExprHandle RollingCov(ExprHandle x, ExprHandle y, uint windowSize, uint minSamples, byte ddof)
    {
        var h = NativeBindings.pl_expr_rolling_cov(x, y, windowSize, minSamples, ddof);
        x.TransferOwnership();
        y.TransferOwnership();
        return ErrorHelper.Check(h);
    }
}