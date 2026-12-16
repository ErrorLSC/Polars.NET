//! .NET 11 conversions between decimals and floating values, which the engine's casts do not follow:
//! - a decimal as a float or a double is correctly rounded (the engine's cast is off by one ulp for about a quarter of
//!   the values);
//! - a float or a double as a decimal is .NET's System.Decimal of its exact binary value, rounded to the target scale
//!   (the engine's cast multiplies in floating point).

use polars::prelude::*;
use std::cmp::Ordering;
use std::fmt::Write as _;

use crate::types::ExprContext;

const fn powers(base: u128) -> [u128; 39] {
    let mut table = [1u128; 39];
    let mut i = 1;
    while i < table.len() {
        table[i] = table[i - 1] * base;
        i += 1;
    }
    table
}

/// 10^0 ..= 10^38, the range of a 38-digit decimal.
const POW10: [u128; 39] = powers(10);
/// 5^0 ..= 5^28 (System.Decimal's largest scale); 5^28 < 2^66, so 5^s times a double's mantissa fits a u128.
const POW5: [u128; 29] = {
    let all = powers(5);
    let mut table = [0u128; 29];
    let mut i = 0;
    while i < table.len() {
        table[i] = all[i];
        i += 1;
    }
    table
};
/// The powers of ten a double holds exactly (5^22 < 2^53).
const POW10_F64: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20,
    1e21, 1e22,
];
/// The powers of ten a float holds exactly (5^10 < 2^24).
const POW10_F32: [f32; 11] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10];

/// A stack buffer for the text of one decimal value ("<39 digits>e-<2 digits>").
struct DigitBuffer {
    bytes: [u8; 48],
    len: usize,
}

impl std::fmt::Write for DigitBuffer {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let end = self.len + s.len();
        self.bytes.get_mut(self.len..end).ok_or(std::fmt::Error)?.copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

/// `digits`·10^-`scale` parsed as `T`, which Rust's float parsing rounds correctly (to `T` directly: no double rounding).
fn parse_scaled<T: std::str::FromStr>(digits: u128, scale: u32) -> T {
    let mut buffer = DigitBuffer { bytes: [0; 48], len: 0 };
    write!(buffer, "{digits}e-{scale}").expect("a 38-digit decimal fits the buffer");
    // SAFETY: only ASCII digits, 'e' and '-' were written.
    let text = unsafe { std::str::from_utf8_unchecked(&buffer.bytes[..buffer.len]) };
    text.parse().ok().expect("decimal digits parse as a float")
}

/// u / 10^scale against k·2^exp, exactly (k < 2^56 and scale ≤ 22, so k·5^scale < 2^108).
fn compare_scaled(u: u128, scale: u32, k: u64, exp: i32) -> Ordering {
    // u / 10^scale vs k·2^exp  ⟺  u vs k·5^scale·2^(exp + scale)
    let a = k as u128 * POW5[scale as usize];
    let shift = exp + scale as i32;
    if shift >= 0 {
        let shift = shift as u32;
        if shift >= a.leading_zeros() { Ordering::Less } else { u.cmp(&(a << shift)) }
    } else {
        let shift = (-shift) as u32;
        if shift >= u.leading_zeros() { Ordering::Greater } else { (u << shift).cmp(&a) }
    }
}

/// u (> 0) as a double within an ulp or two, from two exact u64 conversions.
fn approx_f64(u: u128) -> f64 {
    let high = (u >> 64) as u64;
    if high == 0 { u as u64 as f64 } else { high as f64 * 18446744073709551616.0 + (u as u64) as f64 }
}

/// The nearest value of a binary format to u / 10^scale (u > 0, scale ≤ 22: a normal value), ties to even: a candidate
/// from double arithmetic, checked against its two midpoints exactly and moved by an ulp while it is not the nearest.
/// None when three steps do not settle it. `MANTISSA_BITS` is the format's stored mantissa width, `BIAS` the
/// exponent of its least mantissa bit for a biased exponent of 0 (1075 for a double, 150 for a float).
macro_rules! nearest {
    ($name:ident, $float:ty, $bits:ty, $mantissa_bits:expr, $bias:expr) => {
        fn $name(u: u128, scale: u32) -> Option<$float> {
            let mut candidate = (approx_f64(u) / POW10_F64[scale as usize]) as $float;
            for _ in 0..3 {
                let bits = candidate.to_bits();
                let mantissa = ((bits & ((1 << $mantissa_bits) - 1)) | (1 << $mantissa_bits)) as u64;
                let exponent = ((bits >> $mantissa_bits) as i32 & ((1 << (<$bits>::BITS - 1 - $mantissa_bits)) - 1)) - $bias;
                let (up, down) = (<$float>::from_bits(bits + 1), <$float>::from_bits(bits - 1));
                match compare_scaled(u, scale, 2 * mantissa + 1, exponent - 1) {
                    Ordering::Greater => { candidate = up; continue; }
                    Ordering::Equal => return Some(if mantissa & 1 == 0 { candidate } else { up }),
                    Ordering::Less => {}
                }
                // Below the least mantissa of a binade, the next value down is half as far.
                let (k, e) = if mantissa == 1 << $mantissa_bits { (4 * mantissa - 1, exponent - 2) } else { (2 * mantissa - 1, exponent - 1) };
                match compare_scaled(u, scale, k, e) {
                    Ordering::Less => { candidate = down; continue; }
                    Ordering::Equal => return Some(if mantissa & 1 == 0 { candidate } else { down }),
                    Ordering::Greater => return Some(candidate),
                }
            }
            None
        }
    };
}
nearest!(nearest_f64, f64, u64, 52, 1075);
nearest!(nearest_f32, f32, u32, 23, 150);

/// The decimal `mantissa`·10^-`scale` as the nearest double (ties to even), as .NET 11's (double)decimal: exact
/// operands make one correctly rounded operation (Clinger's fast path); other values below scale 23 are found by
/// exact comparison; the rest are parsed.
fn decimal_to_f64(mantissa: i128, scale: u32) -> f64 {
    let u = mantissa.unsigned_abs();
    let magnitude = if u == 0 {
        0.0
    } else if scale == 0 {
        u as f64
    } else if u < 1 << 53 && scale <= 22 {
        u as f64 / POW10_F64[scale as usize]
    } else if scale <= 22 {
        nearest_f64(u, scale).unwrap_or_else(|| parse_scaled::<f64>(u, scale))
    } else {
        parse_scaled::<f64>(u, scale)
    };
    if mantissa < 0 { -magnitude } else { magnitude }
}

/// The decimal `mantissa`·10^-`scale` as the nearest float (ties to even), rounded once, as .NET 11's (float)decimal.
fn decimal_to_f32(mantissa: i128, scale: u32) -> f32 {
    let u = mantissa.unsigned_abs();
    let magnitude = if u == 0 {
        0.0
    } else if scale == 0 {
        u as f32
    } else if u < 1 << 24 && scale <= 10 {
        u as f32 / POW10_F32[scale as usize]
    } else if scale <= 22 {
        nearest_f32(u, scale).unwrap_or_else(|| parse_scaled::<f32>(u, scale))
    } else {
        parse_scaled::<f32>(u, scale)
    };
    if mantissa < 0 { -magnitude } else { magnitude }
}

/// `value` / 2^`shift`, rounded half to even.
fn shift_right_half_even(value: u128, shift: u32) -> u128 {
    if shift == 0 {
        return value;
    }
    if shift >= 128 {
        // value < 2^127 in every caller, so value / 2^shift < 1/2.
        return 0;
    }
    let quotient = value >> shift;
    let remainder = value & ((1u128 << shift) - 1);
    let half = 1u128 << (shift - 1);
    if remainder > half || (remainder == half && quotient & 1 == 1) { quotient + 1 } else { quotient }
}

/// `value` / `divisor`, rounded half to even.
fn divide_half_even(value: u128, divisor: u128) -> u128 {
    let (quotient, remainder) = (value / divisor, value % divisor);
    let twice = remainder * 2; // remainder < divisor ≤ 10^28: no overflow
    if twice > divisor || (twice == divisor && quotient & 1 == 1) { quotient + 1 } else { quotient }
}

/// |x| = mantissa·2^exponent, for a finite x.
fn binary_parts(x: f64) -> (u64, i32) {
    let bits = x.to_bits();
    let biased = ((bits >> 52) & 0x7FF) as i32;
    let fraction = bits & ((1u64 << 52) - 1);
    if biased == 0 { (fraction, -1074) } else { (fraction | 1u64 << 52, biased - 1075) }
}

/// .NET 11's System.Decimal of a finite double, as its magnitude (mantissa, scale): the exact binary value rounded
/// half to even at the largest scale up to 28 whose mantissa fits 96 bits (29 significant digits while they fit, else
/// 28); None beyond System.Decimal's range.
fn dotnet_decimal_of(x: f64) -> Option<(u128, u32)> {
    let (mantissa, exponent) = binary_parts(x);
    if mantissa == 0 {
        return Some((0, 0));
    }
    // The scale whose mantissa reaches 29 digits is 28 - floor(log10 |x|); this estimate of floor(log10 |x|) is that or
    // one below, so the search starts there or one scale above and steps down.
    let top_bit = 63 - mantissa.leading_zeros() as i32 + exponent;
    let estimate = (top_bit as f64 * std::f64::consts::LOG10_2).floor() as i32;
    let mut scale = (28 - estimate).clamp(0, 28) as u32;
    loop {
        // |x|·10^scale = mantissa·5^scale·2^(exponent + scale); mantissa·5^scale < 2^53·2^66.
        let scaled = mantissa as u128 * POW5[scale as usize];
        let shift = exponent + scale as i32;
        let rounded = if shift >= 0 {
            // A left shift past 96 bits does not fit (a smaller scale may, below).
            if shift < 128 && scaled.leading_zeros() > shift as u32 + 31 { Some(scaled << shift) } else { None }
        } else {
            Some(shift_right_half_even(scaled, (-shift) as u32))
        };
        if let Some(value) = rounded.filter(|&v| v >> 96 == 0) {
            return Some((value, scale));
        }
        if scale == 0 {
            return None;
        }
        scale -= 1;
    }
}

/// floor(d·log2 10) for d = 0..=28: 10^d has that many bits after its leading one.
const LOG2_POW10: [u32; 29] = {
    let mut table = [0u32; 29];
    let mut d = 0;
    while d < table.len() {
        table[d] = 127 - POW10[d].leading_zeros();
        d += 1;
    }
    table
};

/// .NET 11's (decimal)x stored at `scale` (rounded half to even, as Math.Round(value, scale)), as the mantissa of a
/// decimal of `precision` digits; None for NaN, an infinity, or a value beyond System.Decimal or the precision.
fn float_to_decimal(x: f64, precision: u32, scale: u32) -> Option<i128> {
    if !x.is_finite() {
        return None;
    }
    let (digits, from) = dotnet_decimal_of(x)?;
    let stored = if scale >= from {
        digits.checked_mul(POW10[(scale - from) as usize])?
    } else {
        // System.Decimal's value (x rounded at `from` digits) lies within 10^-d / 2 of y = |x|·10^scale, d = from - scale,
        // so rounding it to `scale` rounds y itself, unless y lies that close to a half: only then is it divided.
        let (mantissa, exponent) = binary_parts(x);
        let scaled = mantissa as u128 * POW5[scale as usize]; // y = scaled·2^shift
        let shift = exponent + scale as i32;
        if shift >= 0 {
            scaled << shift // an integer, which System.Decimal holds exactly
        } else if shift <= -128 {
            0 // y < 2^-9: far from a half
        } else {
            let r = (-shift) as u32;
            let (whole, fraction, half) = (scaled >> r, scaled & ((1u128 << r) - 1), 1u128 << (r - 1));
            // 10^-d / 2 is at most 2^(-1 - floor(d·log2 10)): in units of 2^-r, 2^window.
            let window = (r - 1) as i32 - LOG2_POW10[(from - scale) as usize] as i32;
            let distance = fraction.abs_diff(half);
            if distance == 0 || (window >= 0 && distance <= 1u128 << window) {
                divide_half_even(digits, POW10[(from - scale) as usize])
            } else if fraction > half {
                whole + 1
            } else {
                whole
            }
        }
    };
    if stored >= POW10[precision as usize] {
        return None;
    }
    let stored = stored as i128;
    Some(if x.is_sign_negative() { -stored } else { stored })
}

/// A decimal column as `target` (Float32 or Float64), each value correctly rounded; null stays null. A column of any
/// other type takes the engine's cast.
fn dotnet_decimal_to_float(c: Column, target: &DataType) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let DataType::Decimal(_, scale) = s.dtype() else {
        return Ok(s.cast(target)?.into_column());
    };
    let scale = *scale as u32;
    let physical = s.decimal()?.physical();
    let out = match target {
        DataType::Float64 => {
            let ca: Float64Chunked = polars_core::prelude::arity::unary_elementwise_values(physical, |m: i128| decimal_to_f64(m, scale));
            ca.into_series()
        }
        DataType::Float32 => {
            let ca: Float32Chunked = polars_core::prelude::arity::unary_elementwise_values(physical, |m: i128| decimal_to_f32(m, scale));
            ca.into_series()
        }
        other => polars_bail!(ComputeError: "a decimal is converted to Float32 or Float64, not {}", other),
    };
    Ok(out.with_name(s.name().clone()).into_column())
}

/// A float or double column as Decimal(`precision`, `scale`), each value .NET 11's (decimal)x rounded to the scale;
/// null for NaN, an infinity or a value beyond the precision (where .NET throws: an engine cannot fail one row only, and
/// a guard the query puts before the conversion, `!double.IsNaN(x) && …`, must keep working); null stays null. A column
/// of any other type takes the engine's cast.
fn dotnet_float_to_decimal(c: Column, precision: usize, scale: usize) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    if !s.dtype().is_float() {
        return Ok(s.cast(&DataType::Decimal(precision, scale))?.into_column());
    }
    let doubles = s.cast(&DataType::Float64)?; // exact for a float
    let ca: Int128Chunked = polars_core::prelude::arity::unary_elementwise(doubles.f64()?, |v: Option<f64>| {
        v.and_then(|x| float_to_decimal(x, precision as u32, scale as u32))
    });
    Ok(ca.into_decimal_unchecked(precision, scale).into_series().with_name(s.name().clone()).into_column())
}

/// A decimal expression as the floating type of `code` (PlDataTypeKind: Float32 or Float64), each value correctly
/// rounded, as .NET 11's (float)decimal and (double)decimal. Element by element.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_decimal_to_float(expr_ptr: *mut ExprContext, code: i32) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let target = crate::datatypes::PlDataTypeKind::from_i32(code)
            .map(|kind| kind.to_default_datatype())
            .ok_or_else(|| polars_err!(ComputeError: "invalid DataType code: {}", code))?;
        polars_ensure!(matches!(target, DataType::Float32 | DataType::Float64), ComputeError: "a decimal is converted to Float32 or Float64, not {}", target);
        let output = target.clone();
        let function = move |c: Column| dotnet_decimal_to_float(c, &target);
        let output_map = move |_input_schema: &Schema, input_field: &Field| Ok(Field::new(input_field.name().clone(), output.clone()));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

/// A float or double expression as Decimal(`precision`, `scale`): .NET 11's (decimal)x of each value, rounded half to
/// even at the scale; null for NaN, an infinity or a value beyond the precision. Element by element.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_float_to_decimal(expr_ptr: *mut ExprContext, precision: i32, scale: i32) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        polars_ensure!(
            (1..=38).contains(&precision) && (0..=precision).contains(&scale),
            ComputeError: "invalid decimal precision {} and scale {}", precision, scale
        );
        let (precision, scale) = (precision as usize, scale as usize);
        let function = move |c: Column| dotnet_float_to_decimal(c, precision, scale);
        let output_map = move |_input_schema: &Schema, input_field: &Field| {
            Ok(Field::new(input_field.name().clone(), DataType::Decimal(precision, scale)))
        };
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

/// The culture symbols .NET's ToString() of a float or double writes (NumberFormatInfo).
pub(crate) struct NumberSymbols {
    pub(crate) negative: String,
    pub(crate) positive: String,
    pub(crate) separator: String,
    pub(crate) nan: String,
    pub(crate) positive_infinity: String,
    pub(crate) negative_infinity: String,
}

/// The shortest digits that round-trip a finite value and its decimal exponent (`d.ddd × 10^exponent`), from ryu's
/// text of it (`123.456`, `1.2345e17`, `-0.0`). Ryu takes the nearest of the shortest forms and, of two equally near
/// (`630179542433601.25`), the even one, as .NET does. The digits go to `digits`; zero is "0" at exponent 0.
fn shortest_digits(text: &str, digits: &mut String) -> (bool, i32) {
    let (negative, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, exponent) = match body.split_once('e') {
        Some((m, e)) => (m, e.parse::<i32>().expect("an exponent")),
        None => (body, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    digits.clear();
    digits.push_str(whole);
    digits.push_str(fraction);
    // value = digits × 10^(exponent - fraction digits); leading and trailing zeros are not significant.
    let leading = digits.bytes().take_while(|&b| b == b'0').count();
    digits.drain(..leading);
    let trailing = digits.bytes().rev().take_while(|&b| b == b'0').count();
    digits.truncate(digits.len() - trailing);
    if digits.is_empty() {
        digits.push('0');
        return (negative, 0);
    }
    let scaled = exponent - fraction.len() as i32 + trailing as i32;
    (negative, scaled + digits.len() as i32 - 1)
}

/// Writes a finite value as .NET's ToString() does ("R": the shortest digits that round-trip): fixed-point unless the
/// decimal point lies beyond `round_trip_digits` (17 for a double, 9 for a float: .NET's max(digits, round-trip digits),
/// as the shortest form has no more) or more than three places left of the digits, then `d.dddE+XX` (two exponent
/// digits at least). -0.0 is "-0".
fn write_dotnet_shortest(out: &mut String, negative: bool, digits: &str, exponent: i32, round_trip_digits: usize, symbols: &NumberSymbols) {
    write_dotnet_general(out, negative, digits, exponent, round_trip_digits, 'E', symbols)
}

/// Writes significant `digits` × 10^`exponent` as .NET's "G" does: fixed-point unless the exponent is `precision` or more,
/// or below -4, then `d.dddE+XX` with the letter given (two exponent digits at least, signed by the culture).
fn write_dotnet_general(out: &mut String, negative: bool, digits: &str, exponent: i32, precision: usize, letter: char, symbols: &NumberSymbols) {
    let round_trip_digits = precision;
    let count = digits.len();
    let scale = exponent + 1; // digits before the decimal point
    if negative {
        out.push_str(&symbols.negative);
    }
    if scale > round_trip_digits as i32 || scale < -3 {
        out.push_str(&digits[..1]);
        if count > 1 {
            out.push_str(&symbols.separator);
            out.push_str(&digits[1..]);
        }
        out.push(letter);
        out.push_str(if exponent < 0 { &symbols.negative } else { &symbols.positive });
        write!(out, "{:02}", exponent.unsigned_abs()).expect("writing to a String");
    } else if scale <= 0 {
        out.push('0');
        out.push_str(&symbols.separator);
        (0..-scale).for_each(|_| out.push('0'));
        out.push_str(digits);
    } else if (scale as usize) < count {
        out.push_str(&digits[..scale as usize]);
        out.push_str(&symbols.separator);
        out.push_str(&digits[scale as usize..]);
    } else {
        out.push_str(digits);
        (count..scale as usize).for_each(|_| out.push('0'));
    }
}

/// A float or double column as .NET's ToString() writes each value under the culture of `symbols`; null stays null.
fn dotnet_float_to_string(c: Column, symbols: &NumberSymbols) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let (mut ryu, mut digits) = (ryu::Buffer::new(), String::new());
    let ca = match s.dtype() {
        DataType::Float64 => s.f64()?.apply_into_string_amortized(|x: f64, out: &mut String| {
            if x.is_nan() {
                out.push_str(&symbols.nan)
            } else if x.is_infinite() {
                out.push_str(if x > 0.0 { &symbols.positive_infinity } else { &symbols.negative_infinity })
            } else {
                let (negative, exponent) = shortest_digits(ryu.format_finite(x), &mut digits);
                write_dotnet_shortest(out, negative, &digits, exponent, 17, symbols)
            }
        }),
        DataType::Float32 => s.f32()?.apply_into_string_amortized(|x: f32, out: &mut String| {
            if x.is_nan() {
                out.push_str(&symbols.nan)
            } else if x.is_infinite() {
                out.push_str(if x > 0.0 { &symbols.positive_infinity } else { &symbols.negative_infinity })
            } else {
                let (negative, exponent) = shortest_digits(ryu.format_finite(x), &mut digits);
                write_dotnet_shortest(out, negative, &digits, exponent, 9, symbols)
            }
        }),
        other => polars_bail!(ComputeError: ".NET float formatting takes Float32 or Float64, not {}", other),
    };
    Ok(ca.into_series().with_name(s.name().clone()).into_column())
}

/// A float or double expression as .NET's ToString() of each value (the shortest round-trip digits, laid out as .NET
/// does) with the culture symbols given (UTF-8): negative and positive signs, decimal separator, NaN, infinities.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_float_to_string(
    expr_ptr: *mut ExprContext,
    negative: *const std::os::raw::c_char,
    positive: *const std::os::raw::c_char,
    separator: *const std::os::raw::c_char,
    nan: *const std::os::raw::c_char,
    positive_infinity: *const std::os::raw::c_char,
    negative_infinity: *const std::os::raw::c_char,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let text = |p: *const std::os::raw::c_char| {
            crate::utils::ptr_to_str(p).map(str::to_owned).map_err(|e| polars_err!(ComputeError: "a culture symbol is not UTF-8: {}", e))
        };
        let symbols = std::sync::Arc::new(NumberSymbols {
            negative: text(negative)?,
            positive: text(positive)?,
            separator: text(separator)?,
            nan: text(nan)?,
            positive_infinity: text(positive_infinity)?,
            negative_infinity: text(negative_infinity)?,
        });
        let function = move |c: Column| dotnet_float_to_string(c, &symbols);
        let output_map = |_input_schema: &Schema, input_field: &Field| Ok(Field::new(input_field.name().clone(), DataType::String));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

/// .NET's ToString of a float or double by "E<precision>" (`letter` 'E' or 'e': one digit, the separator and `precision`
/// more, then the letter and a signed exponent of three digits at least) or "G<precision>" ('G' or 'g': `precision`
/// significant digits without trailing zeros, as write_dotnet_general lays them out; precision 0 is the shortest
/// round-trip form, as "R"). The digits are of the exact binary value (a float's too), ties to even; the sign is the sign
/// bit's (-0.0 is "-0E+000", "-0").
fn write_float_scientific(out: &mut String, scratch: &mut String, digits: &mut String, x: f64, single: bool, letter: char, precision: usize, symbols: &NumberSymbols) {
    if x.is_nan() {
        return out.push_str(&symbols.nan);
    }
    if x.is_infinite() {
        return out.push_str(if x > 0.0 { &symbols.positive_infinity } else { &symbols.negative_infinity });
    }
    scratch.clear();
    if letter == 'E' || letter == 'e' {
        write!(scratch, "{:.*e}", precision, x).expect("writing to a String");
        let (negative, body) = match scratch.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, scratch.as_str()),
        };
        let (mantissa, exponent) = body.split_once('e').expect("an exponent");
        let exponent: i32 = exponent.parse().expect("an exponent");
        if negative {
            out.push_str(&symbols.negative);
        }
        match mantissa.split_once('.') {
            Some((whole, fraction)) => {
                out.push_str(whole);
                out.push_str(&symbols.separator);
                out.push_str(fraction);
            }
            None => out.push_str(mantissa),
        }
        out.push(letter);
        out.push_str(if exponent < 0 { &symbols.negative } else { &symbols.positive });
        write!(out, "{:03}", exponent.unsigned_abs()).expect("writing to a String");
    } else if precision == 0 {
        let mut ryu = ryu::Buffer::new();
        let (text, round_trip_digits) = if single { (ryu.format_finite(x as f32), 9) } else { (ryu.format_finite(x), 17) };
        let (negative, exponent) = shortest_digits(text, digits);
        write_dotnet_general(out, negative, digits, exponent, round_trip_digits, if letter == 'g' { 'e' } else { 'E' }, symbols)
    } else {
        write!(scratch, "{:.*e}", precision - 1, x).expect("writing to a String");
        let (negative, exponent) = shortest_digits(scratch, digits);
        write_dotnet_general(out, negative, digits, exponent, precision, if letter == 'g' { 'e' } else { 'E' }, symbols)
    }
}

/// A float or double column as .NET's ToString("E<precision>") or ("G<precision>") writes each value under the culture of
/// `symbols` (write_float_scientific); null stays null.
fn dotnet_float_scientific(c: Column, letter: char, precision: usize, symbols: &NumberSymbols) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let single = match s.dtype() {
        DataType::Float32 => true,
        DataType::Float64 => false,
        other => polars_bail!(ComputeError: ".NET scientific formatting takes Float32 or Float64, not {}", other),
    };
    let (mut scratch, mut digits) = (String::new(), String::new());
    let ca = s
        .cast(&DataType::Float64)?
        .f64()?
        .apply_into_string_amortized(|x: f64, out: &mut String| write_float_scientific(out, &mut scratch, &mut digits, x, single, letter, precision, symbols));
    Ok(ca.into_series().with_name(s.name().clone()).into_column())
}

/// A float or double expression as .NET's ToString("E<precision>") or ("G<precision>") of each value (`letter` 'E', 'e',
/// 'G' or 'g'; "G0" is the shortest round-trip form), with the culture symbols given (UTF-8).
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_float_scientific(
    expr_ptr: *mut ExprContext,
    letter: u16,
    precision: i32,
    negative: *const std::os::raw::c_char,
    positive: *const std::os::raw::c_char,
    separator: *const std::os::raw::c_char,
    nan: *const std::os::raw::c_char,
    positive_infinity: *const std::os::raw::c_char,
    negative_infinity: *const std::os::raw::c_char,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let letter = char::from_u32(letter as u32).filter(|c| "EeGg".contains(*c));
        polars_ensure!(letter.is_some() && precision >= 0, ComputeError: "no .NET scientific format {:?}{}", letter, precision);
        let (letter, precision) = (letter.unwrap(), precision as usize);
        let text = |p: *const std::os::raw::c_char| {
            crate::utils::ptr_to_str(p).map(str::to_owned).map_err(|e| polars_err!(ComputeError: "a culture symbol is not UTF-8: {}", e))
        };
        let symbols = std::sync::Arc::new(NumberSymbols {
            negative: text(negative)?,
            positive: text(positive)?,
            separator: text(separator)?,
            nan: text(nan)?,
            positive_infinity: text(positive_infinity)?,
            negative_infinity: text(negative_infinity)?,
        });
        let function = move |c: Column| dotnet_float_scientific(c, letter, precision, &symbols);
        let output_map = |_input_schema: &Schema, input_field: &Field| Ok(Field::new(input_field.name().clone(), DataType::String));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

/// How .NET's "N" format writes the digits before the decimal point and the negative sign (NumberFormatInfo's
/// NumberGroupSeparator, NumberGroupSizes and NumberNegativePattern).
pub(crate) struct NumberGroups {
    pub(crate) separator: String,
    pub(crate) sizes: Vec<usize>,
    pub(crate) negative_pattern: i32,
}

/// Writes the digits `whole` in groups as .NET does: the sizes go from the decimal point leftward, the last repeating;
/// a size of 0 leaves the rest one group (`[3, 0]`: 1234,567), and a first of 0 none.
pub(crate) fn write_grouped(out: &mut String, whole: &str, groups: &NumberGroups) {
    let (count, mut cuts, mut end, mut i) = (whole.len(), Vec::new(), 0, 0);
    while let Some(&size) = groups.sizes.get(i.min(groups.sizes.len().saturating_sub(1))) {
        end += size;
        if size == 0 || end >= count {
            break;
        }
        cuts.push(count - end);
        i += 1;
    }
    let mut start = 0;
    for &cut in cuts.iter().rev() {
        out.push_str(&whole[start..cut]);
        out.push_str(&groups.separator);
        start = cut;
    }
    out.push_str(&whole[start..]);
}

/// Writes the fixed-point text `fixed` ("-1234.50", as Rust or a decimal writes it: '-', digits, '.') as .NET's "F"
/// (`groups` None: the negative sign, the digits, the culture's separator) or "N" (grouped, the sign where the negative
/// pattern puts it: 0 "(n)", 1 "-n", 2 "- n", 3 "n-", 4 "n -").
fn write_fixed(out: &mut String, fixed: &str, symbols: &NumberSymbols, groups: Option<&NumberGroups>) {
    let (negative, body) = match fixed.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, fixed),
    };
    let (whole, fraction) = body.split_once('.').unwrap_or((body, ""));
    let pattern = match (negative, groups) {
        (false, _) => -1,
        (true, None) => 1,
        (true, Some(g)) => g.negative_pattern,
    };
    match pattern {
        0 => out.push('('),
        1 => out.push_str(&symbols.negative),
        2 => {
            out.push_str(&symbols.negative);
            out.push(' ')
        }
        _ => {}
    }
    match groups {
        Some(g) => write_grouped(out, whole, g),
        None => out.push_str(whole),
    }
    if !fraction.is_empty() {
        out.push_str(&symbols.separator);
        out.push_str(fraction);
    }
    match pattern {
        0 => out.push(')'),
        3 => out.push_str(&symbols.negative),
        4 => {
            out.push(' ');
            out.push_str(&symbols.negative)
        }
        _ => {}
    }
}

/// .NET's ToString("F<digits>") or ("N<digits>") of a floating value: its exact binary value rounded to `digits` places,
/// ties to even (0.125 is "0.12"); the sign is the sign bit's (-0.001 is "-0.00"). A float is its exact value too.
fn write_float_fixed(out: &mut String, scratch: &mut String, x: f64, digits: usize, symbols: &NumberSymbols, groups: Option<&NumberGroups>) {
    if x.is_nan() {
        out.push_str(&symbols.nan)
    } else if x.is_infinite() {
        out.push_str(if x > 0.0 { &symbols.positive_infinity } else { &symbols.negative_infinity })
    } else {
        scratch.clear();
        write!(scratch, "{:.*}", digits, x).expect("writing to a String");
        write_fixed(out, scratch, symbols, groups)
    }
}

/// The fixed-point text of a decimal's unscaled value at `scale` ("-1234.50"): a decimal has no negative zero.
fn decimal_fixed(scratch: &mut String, unscaled: i128, scale: usize) {
    scratch.clear();
    if unscaled < 0 {
        scratch.push('-');
    }
    let digits = unscaled.unsigned_abs().to_string();
    let padded = format!("{:0>width$}", digits, width = scale + 1);
    let point = padded.len() - scale;
    scratch.push_str(&padded[..point]);
    if scale > 0 {
        scratch.push('.');
        scratch.push_str(&padded[point..]);
    }
}

/// A float, double or decimal column as .NET's ToString("F<digits>") (`groups` None) or ("N<digits>") writes each value
/// under the culture of `symbols`; a decimal is written at its scale (the caller rounds it to the digits first). Null
/// stays null.
fn dotnet_fixed_text(c: Column, digits: usize, symbols: &NumberSymbols, groups: Option<&NumberGroups>) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let mut scratch = String::new();
    let ca: StringChunked = match s.dtype() {
        DataType::Float64 | DataType::Float32 => s
            .cast(&DataType::Float64)?
            .f64()?
            .apply_into_string_amortized(|x: f64, out: &mut String| write_float_fixed(out, &mut scratch, x, digits, symbols, groups)),
        DataType::Decimal(_, scale) => {
            let scale = *scale;
            let decimals = s.decimal()?;
            decimals
                .physical()
                .apply_into_string_amortized(|v: i128, out: &mut String| {
                    decimal_fixed(&mut scratch, v, scale);
                    write_fixed(out, &scratch, symbols, groups)
                })
        }
        other => polars_bail!(ComputeError: ".NET fixed-point formatting takes Float32, Float64 or Decimal, not {}", other),
    };
    Ok(ca.into_series().with_name(s.name().clone()).into_column())
}

/// A float, double or decimal expression as .NET's ToString("F<digits>") or, with a group separator (not null),
/// ("N<digits>") of each value, with the culture symbols given (UTF-8) and, for "N", the group sizes and negative pattern.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_fixed_text(
    expr_ptr: *mut ExprContext,
    digits: i32,
    negative: *const std::os::raw::c_char,
    separator: *const std::os::raw::c_char,
    nan: *const std::os::raw::c_char,
    positive_infinity: *const std::os::raw::c_char,
    negative_infinity: *const std::os::raw::c_char,
    group_separator: *const std::os::raw::c_char,
    group_sizes: *const i32,
    group_sizes_len: usize,
    negative_pattern: i32,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        polars_ensure!(digits >= 0, ComputeError: "a fixed-point format of {} digits", digits);
        let text = |p: *const std::os::raw::c_char| {
            crate::utils::ptr_to_str(p).map(str::to_owned).map_err(|e| polars_err!(ComputeError: "a culture symbol is not UTF-8: {}", e))
        };
        let symbols = std::sync::Arc::new(NumberSymbols {
            negative: text(negative)?,
            positive: String::new(),
            separator: text(separator)?,
            nan: text(nan)?,
            positive_infinity: text(positive_infinity)?,
            negative_infinity: text(negative_infinity)?,
        });
        let groups = if group_separator.is_null() {
            None
        } else {
            let sizes = if group_sizes_len == 0 { &[][..] } else { unsafe { std::slice::from_raw_parts(group_sizes, group_sizes_len) } };
            polars_ensure!(sizes.iter().all(|&n| n >= 0), ComputeError: "negative group sizes {:?}", sizes);
            Some(NumberGroups { separator: text(group_separator)?, sizes: sizes.iter().map(|&n| n as usize).collect(), negative_pattern })
        };
        let groups = std::sync::Arc::new(groups);
        let digits = digits as usize;
        let function = move |c: Column| dotnet_fixed_text(c, digits, &symbols, groups.as_ref().as_ref());
        let output_map = |_input_schema: &Schema, input_field: &Field| Ok(Field::new(input_field.name().clone(), DataType::String));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

/// How .NET's "P" format lays out a percentage (NumberFormatInfo's PercentSymbol, PercentGroupSeparator,
/// PercentGroupSizes, PercentPositivePattern and PercentNegativePattern).
struct PercentLayout {
    symbol: String,
    groups: NumberGroups,
    positive_pattern: usize,
    negative_pattern: usize,
}

/// The patterns of NumberFormatInfo.PercentPositivePattern and PercentNegativePattern: `n` the number, `%` the percent
/// symbol, `-` the negative sign.
const PERCENT_POSITIVE: [&str; 4] = ["n %", "n%", "%n", "% n"];
const PERCENT_NEGATIVE: [&str; 12] = ["-n %", "-n%", "-%n", "%-n", "%n-", "n-%", "n%-", "-% n", "n %-", "% n-", "% -n", "n- %"];

/// Writes the fixed-point text `fixed` of a percentage ("-1234.50": the value times 100) as .NET's "P" does: the digits
/// grouped, the culture's separator, laid out by the pattern of its sign.
fn write_percent(out: &mut String, fixed: &str, symbols: &NumberSymbols, layout: &PercentLayout) {
    let (negative, body) = match fixed.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, fixed),
    };
    let pattern = if negative { PERCENT_NEGATIVE[layout.negative_pattern] } else { PERCENT_POSITIVE[layout.positive_pattern] };
    for c in pattern.chars() {
        match c {
            'n' => {
                let (whole, fraction) = body.split_once('.').unwrap_or((body, ""));
                write_grouped(out, whole, &layout.groups);
                if !fraction.is_empty() {
                    out.push_str(&symbols.separator);
                    out.push_str(fraction);
                }
            }
            '%' => out.push_str(&layout.symbol),
            '-' => out.push_str(&symbols.negative),
            other => out.push(other),
        }
    }
}

/// The fixed-point text of a floating value times 100 at `digits` places, as .NET's "P" rounds it: the exact binary
/// value at `digits` + 2 places, ties to even (0.125 at 0 is 12), its decimal point moved two places right.
fn float_percent_fixed(scratch: &mut String, x: f64, digits: usize) {
    scratch.clear();
    write!(scratch, "{:.*}", digits + 2, x).expect("writing to a String");
    let negative = scratch.starts_with('-');
    let body = scratch.trim_start_matches('-');
    let (whole, fraction) = body.split_once('.').expect("a fraction of two digits at least");
    let shifted_whole = format!("{}{}", whole, &fraction[..2]);
    let shifted_whole = shifted_whole.trim_start_matches('0');
    let text = format!(
        "{}{}{}{}",
        if negative { "-" } else { "" },
        if shifted_whole.is_empty() { "0" } else { shifted_whole },
        if digits > 0 { "." } else { "" },
        &fraction[2..]
    );
    scratch.clear();
    scratch.push_str(&text);
}

/// A float, double or decimal column as .NET's ToString("P<digits>") writes each value under the culture of `symbols`
/// and `layout`; a decimal is the percentage itself (the caller multiplies by 100 and rounds it), written at its scale.
fn dotnet_percent_text(c: Column, digits: usize, symbols: &NumberSymbols, layout: &PercentLayout) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let mut scratch = String::new();
    let ca: StringChunked = match s.dtype() {
        DataType::Float64 | DataType::Float32 => s.cast(&DataType::Float64)?.f64()?.apply_into_string_amortized(|x: f64, out: &mut String| {
            if x.is_nan() {
                out.push_str(&symbols.nan)
            } else if x.is_infinite() {
                out.push_str(if x > 0.0 { &symbols.positive_infinity } else { &symbols.negative_infinity })
            } else {
                float_percent_fixed(&mut scratch, x, digits);
                write_percent(out, &scratch, symbols, layout)
            }
        }),
        DataType::Decimal(_, scale) => {
            let scale = *scale;
            s.decimal()?.physical().apply_into_string_amortized(|v: i128, out: &mut String| {
                decimal_fixed(&mut scratch, v, scale);
                write_percent(out, &scratch, symbols, layout)
            })
        }
        other => polars_bail!(ComputeError: ".NET percent formatting takes Float32, Float64 or Decimal, not {}", other),
    };
    Ok(ca.into_series().with_name(s.name().clone()).into_column())
}

/// A float, double or decimal expression as .NET's ToString("P<digits>") of each value, with the culture's symbols
/// (UTF-8: the negative sign, the percent decimal separator, NaN and the infinities) and its percent layout.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_percent_text(
    expr_ptr: *mut ExprContext,
    digits: i32,
    negative: *const std::os::raw::c_char,
    separator: *const std::os::raw::c_char,
    nan: *const std::os::raw::c_char,
    positive_infinity: *const std::os::raw::c_char,
    negative_infinity: *const std::os::raw::c_char,
    percent_symbol: *const std::os::raw::c_char,
    group_separator: *const std::os::raw::c_char,
    group_sizes: *const i32,
    group_sizes_len: usize,
    positive_pattern: i32,
    negative_pattern: i32,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        polars_ensure!(digits >= 0, ComputeError: "a percent format of {} digits", digits);
        polars_ensure!((0..4).contains(&positive_pattern) && (0..12).contains(&negative_pattern),
            ComputeError: "no percent patterns {} and {}", positive_pattern, negative_pattern);
        let text = |p: *const std::os::raw::c_char| {
            crate::utils::ptr_to_str(p).map(str::to_owned).map_err(|e| polars_err!(ComputeError: "a culture symbol is not UTF-8: {}", e))
        };
        let symbols = std::sync::Arc::new(NumberSymbols {
            negative: text(negative)?,
            positive: String::new(),
            separator: text(separator)?,
            nan: text(nan)?,
            positive_infinity: text(positive_infinity)?,
            negative_infinity: text(negative_infinity)?,
        });
        let sizes = if group_sizes_len == 0 { &[][..] } else { unsafe { std::slice::from_raw_parts(group_sizes, group_sizes_len) } };
        polars_ensure!(sizes.iter().all(|&n| n >= 0), ComputeError: "negative group sizes {:?}", sizes);
        let layout = std::sync::Arc::new(PercentLayout {
            symbol: text(percent_symbol)?,
            groups: NumberGroups { separator: text(group_separator)?, sizes: sizes.iter().map(|&n| n as usize).collect(), negative_pattern: 1 },
            positive_pattern: positive_pattern as usize,
            negative_pattern: negative_pattern as usize,
        });
        let digits = digits as usize;
        let function = move |c: Column| dotnet_percent_text(c, digits, &symbols, &layout);
        let output_map = |_input_schema: &Schema, input_field: &Field| Ok(Field::new(input_field.name().clone(), DataType::String));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn invariant() -> NumberSymbols {
        NumberSymbols {
            negative: "-".into(),
            positive: "+".into(),
            separator: ".".into(),
            nan: "NaN".into(),
            positive_infinity: "Infinity".into(),
            negative_infinity: "-Infinity".into(),
        }
    }

    fn fixed(x: f64, digits: usize, groups: Option<&NumberGroups>) -> String {
        let (mut out, mut scratch) = (String::new(), String::new());
        write_float_fixed(&mut out, &mut scratch, x, digits, &invariant(), groups);
        out
    }

    fn scientific(x: f64, single: bool, format: &str) -> String {
        let (mut out, mut scratch, mut digits) = (String::new(), String::new(), String::new());
        let letter = format.chars().next().unwrap();
        let precision = if format.len() > 1 { format[1..].parse().unwrap() } else if letter == 'E' || letter == 'e' { 6 } else { 0 };
        write_float_scientific(&mut out, &mut scratch, &mut digits, x, single, letter, precision, &invariant());
        out
    }

    fn percent(x: f64, digits: usize, positive_pattern: usize, negative_pattern: usize, group: &str, separator: &str) -> String {
        let (mut out, mut scratch) = (String::new(), String::new());
        let symbols = NumberSymbols { separator: separator.into(), ..invariant() };
        let layout = PercentLayout {
            symbol: "%".into(),
            groups: NumberGroups { separator: group.into(), sizes: vec![3], negative_pattern: 1 },
            positive_pattern,
            negative_pattern,
        };
        if x.is_nan() || x.is_infinite() {
            return if x.is_nan() { "NaN".into() } else { "Infinity".into() };
        }
        float_percent_fixed(&mut scratch, x, digits);
        write_percent(&mut out, &scratch, &symbols, &layout);
        out
    }

    // .NET 11's text of each under the invariant culture (probe, 2026-12-16): the exact value times 100, ties to even.
    #[test]
    fn percentages_are_written_as_dotnet_writes_them() {
        let values = [0.125, 0.0005, 0.005, 0.015, 0.025, 1.005, -0.5, -0.0, -0.00001, 1234.5678, 0.1 + 0.2, 2.675];
        let cases: [(usize, [&str; 12]); 4] = [
            (0, ["12 %", "0 %", "1 %", "1 %", "3 %", "100 %", "-50 %", "-0 %", "-0 %", "123,457 %", "30 %", "267 %"]),
            (1, ["12.5 %", "0.1 %", "0.5 %", "1.5 %", "2.5 %", "100.5 %", "-50.0 %", "-0.0 %", "-0.0 %", "123,456.8 %", "30.0 %", "267.5 %"]),
            (2, ["12.50 %", "0.05 %", "0.50 %", "1.50 %", "2.50 %", "100.50 %", "-50.00 %", "-0.00 %", "-0.00 %", "123,456.78 %", "30.00 %", "267.50 %"]),
            (3, ["12.500 %", "0.050 %", "0.500 %", "1.500 %", "2.500 %", "100.500 %", "-50.000 %", "-0.000 %", "-0.001 %", "123,456.780 %", "30.000 %", "267.500 %"]),
        ];
        for (digits, expected) in cases {
            for (x, text) in values.iter().zip(expected) {
                assert_eq!(percent(*x, digits, 0, 0, ",", "."), text, "{x}.ToString(\"P{digits}\")");
            }
        }
        assert_eq!(percent(16777216.0, 1, 0, 0, ",", "."), "1,677,721,600.0 %");
        // en-US, tr-TR and de-DE's patterns and separators.
        assert_eq!(percent(12.345, 1, 1, 1, ",", "."), "1,234.5%");
        assert_eq!(percent(-12.345, 1, 1, 1, ",", "."), "-1,234.5%");
        assert_eq!(percent(12.345, 1, 2, 2, ".", ","), "%1.234,5");
        assert_eq!(percent(-12.345, 1, 2, 2, ".", ","), "-%1.234,5");
        assert_eq!(percent(-12.345, 1, 0, 0, ".", ","), "-1.234,5 %");
        assert_eq!(percent(-0.5, 0, 0, 11, ",", "."), "50- %");
    }

    // .NET 11's text of each under the invariant culture (probe, 2026-12-16).
    #[test]
    fn floats_are_written_as_dotnet_scientific_and_general() {
        let values = [0.0, -0.0, 12345.678, 0.125, 2.5, 0.375, 9.99, 9.5, 99.95, 1.7976931348623157e308, 5e-324, 1e-5, 0.0001, 1e15, 1e16, 1e17, -1.5e-7, 2.675, f64::NAN, f64::NEG_INFINITY];
        let cases: [(&str, [&str; 20]); 12] = [
            ("E", ["0.000000E+000", "-0.000000E+000", "1.234568E+004", "1.250000E-001", "2.500000E+000", "3.750000E-001", "9.990000E+000", "9.500000E+000", "9.995000E+001", "1.797693E+308", "4.940656E-324", "1.000000E-005", "1.000000E-004", "1.000000E+015", "1.000000E+016", "1.000000E+017", "-1.500000E-007", "2.675000E+000", "NaN", "-Infinity"]),
            ("E0", ["0E+000", "-0E+000", "1E+004", "1E-001", "2E+000", "4E-001", "1E+001", "1E+001", "1E+002", "2E+308", "5E-324", "1E-005", "1E-004", "1E+015", "1E+016", "1E+017", "-1E-007", "3E+000", "NaN", "-Infinity"]),
            ("E1", ["0.0E+000", "-0.0E+000", "1.2E+004", "1.2E-001", "2.5E+000", "3.8E-001", "1.0E+001", "9.5E+000", "1.0E+002", "1.8E+308", "4.9E-324", "1.0E-005", "1.0E-004", "1.0E+015", "1.0E+016", "1.0E+017", "-1.5E-007", "2.7E+000", "NaN", "-Infinity"]),
            ("e3", ["0.000e+000", "-0.000e+000", "1.235e+004", "1.250e-001", "2.500e+000", "3.750e-001", "9.990e+000", "9.500e+000", "9.995e+001", "1.798e+308", "4.941e-324", "1.000e-005", "1.000e-004", "1.000e+015", "1.000e+016", "1.000e+017", "-1.500e-007", "2.675e+000", "NaN", "-Infinity"]),
            ("G", ["0", "-0", "12345.678", "0.125", "2.5", "0.375", "9.99", "9.5", "99.95", "1.7976931348623157E+308", "5E-324", "1E-05", "0.0001", "1000000000000000", "10000000000000000", "1E+17", "-1.5E-07", "2.675", "NaN", "-Infinity"]),
            ("G1", ["0", "-0", "1E+04", "0.1", "2", "0.4", "1E+01", "1E+01", "1E+02", "2E+308", "5E-324", "1E-05", "0.0001", "1E+15", "1E+16", "1E+17", "-1E-07", "3", "NaN", "-Infinity"]),
            ("G2", ["0", "-0", "1.2E+04", "0.12", "2.5", "0.38", "10", "9.5", "1E+02", "1.8E+308", "4.9E-324", "1E-05", "0.0001", "1E+15", "1E+16", "1E+17", "-1.5E-07", "2.7", "NaN", "-Infinity"]),
            ("G3", ["0", "-0", "1.23E+04", "0.125", "2.5", "0.375", "9.99", "9.5", "100", "1.8E+308", "4.94E-324", "1E-05", "0.0001", "1E+15", "1E+16", "1E+17", "-1.5E-07", "2.67", "NaN", "-Infinity"]),
            ("g4", ["0", "-0", "1.235e+04", "0.125", "2.5", "0.375", "9.99", "9.5", "99.95", "1.798e+308", "4.941e-324", "1e-05", "0.0001", "1e+15", "1e+16", "1e+17", "-1.5e-07", "2.675", "NaN", "-Infinity"]),
            ("G15", ["0", "-0", "12345.678", "0.125", "2.5", "0.375", "9.99", "9.5", "99.95", "1.79769313486232E+308", "4.94065645841247E-324", "1E-05", "0.0001", "1E+15", "1E+16", "1E+17", "-1.5E-07", "2.675", "NaN", "-Infinity"]),
            ("G17", ["0", "-0", "12345.678", "0.125", "2.5", "0.375", "9.9900000000000002", "9.5", "99.950000000000003", "1.7976931348623157E+308", "4.9406564584124654E-324", "1.0000000000000001E-05", "0.0001", "1000000000000000", "10000000000000000", "1E+17", "-1.4999999999999999E-07", "2.6749999999999998", "NaN", "-Infinity"]),
            ("G20", ["0", "-0", "12345.677999999999884", "0.125", "2.5", "0.375", "9.9900000000000002132", "9.5", "99.950000000000002842", "1.7976931348623157081E+308", "4.9406564584124654418E-324", "1.0000000000000000818E-05", "0.00010000000000000000479", "1000000000000000", "10000000000000000", "100000000000000000", "-1.4999999999999999321E-07", "2.6749999999999998224", "NaN", "-Infinity"]),
        ];
        for (format, expected) in cases {
            for (x, text) in values.iter().zip(expected) {
                assert_eq!(scientific(*x, false, format), text, "{x}.ToString(\"{format}\")");
            }
        }
        let singles = [(0.1f32, ["1.00E-001", "0.1", "0.100000001"]), (16777216f32, ["1.68E+007", "1.68E+07", "16777216"]), (3.4028235e38f32, ["3.40E+038", "3.4E+38", "3.40282347E+38"]), (1e-45f32, ["1.40E-045", "1.4E-45", "1.40129846E-45"]), (-0.0f32, ["-0.00E+000", "-0", "-0"])];
        for (x, [e2, g3, g9]) in singles {
            assert_eq!(scientific(x as f64, true, "E2"), e2);
            assert_eq!(scientific(x as f64, true, "G3"), g3);
            assert_eq!(scientific(x as f64, true, "G9"), g9);
        }
        assert_eq!(scientific(3.4028235e38f32 as f64, true, "G"), "3.4028235E+38");
        assert_eq!(scientific(1e-45f32 as f64, true, "G"), "1E-45");
    }

    // .NET 11's text of each (fmtprobe, 2026-12-16).
    #[test]
    fn floats_are_written_as_dotnet_fixed_point() {
        let cases: &[(f64, usize, &str)] = &[
            (0.125, 2, "0.12"),
            (0.375, 2, "0.38"),
            (2.5, 0, "2"),
            (-2.5, 0, "-2"),
            (2.675, 2, "2.67"),
            (-0.001, 2, "-0.00"),
            (-0.0, 0, "-0"),
            (-0.4, 0, "-0"),
            (0.1, 20, "0.10000000000000000555"),
            (1.0 / 3.0, 30, "0.333333333333333314829616256247"),
            (0.1, 60, "0.100000000000000005551115123125782702118158340454101562500000"),
            (0.1f32 as f64, 20, "0.10000000149011611938"),
            (123456.7f32 as f64, 3, "123456.703"),
            (1.7976931348623157e308, 0, "179769313486231570814527423731704356798070567525844996598917476803157260780028538760589558632766878171540458953514382464234321326889464182768467546703537516986049910576551282076245490090389328944075868508455133942304583236903222948165808559332123348274797826204144723168738177180919299881250404026184124858368"),
            (f64::NAN, 2, "NaN"),
            (f64::NEG_INFINITY, 2, "-Infinity"),
        ];
        for &(x, digits, expected) in cases {
            assert_eq!(fixed(x, digits, None), expected, "{x:e} F{digits}");
        }
        let tiny = fixed(5e-324, 330, None);
        assert!(tiny.starts_with("0.000") && tiny.ends_with("4940656") && tiny.len() == 332, "{tiny}");
    }

    #[test]
    fn digits_are_grouped_as_dotnet_writes_them() {
        let groups = |sizes: &[usize], pattern| NumberGroups { separator: ",".into(), sizes: sizes.to_vec(), negative_pattern: pattern };
        let cases: &[(f64, usize, &[usize], i32, &str)] = &[
            (-1234567.891, 2, &[3], 1, "-1,234,567.89"),
            (1234567890123.5, 0, &[3], 1, "1,234,567,890,124"),
            (-1234567.891, 2, &[3, 2], 1, "-12,34,567.89"),
            (1234567890123.5, 2, &[3, 2], 1, "12,34,56,78,90,123.50"),
            (1234567.0, 0, &[3, 0], 1, "1234,567"),
            (1234567.0, 0, &[0], 1, "1234567"),
            (1234567.0, 0, &[], 1, "1234567"),
            (999.0, 0, &[3], 1, "999"),
            (-0.001, 0, &[3], 1, "-0"),
            (-1234.5, 1, &[3], 0, "(1,234.5)"),
            (-1234.5, 1, &[3], 2, "- 1,234.5"),
            (-1234.5, 1, &[3], 3, "1,234.5-"),
            (-1234.5, 1, &[3], 4, "1,234.5 -"),
            (f64::NEG_INFINITY, 2, &[3], 0, "-Infinity"),
        ];
        for &(x, digits, sizes, pattern, expected) in cases {
            assert_eq!(fixed(x, digits, Some(&groups(sizes, pattern))), expected, "{x:e} N{digits} {sizes:?} pattern {pattern}");
        }
    }

    #[test]
    fn decimals_are_written_at_their_scale() {
        let text = |v: i128, scale: usize| {
            let (mut out, mut scratch) = (String::new(), String::new());
            decimal_fixed(&mut scratch, v, scale);
            write_fixed(&mut out, &scratch, &invariant(), Some(&NumberGroups { separator: ",".into(), sizes: vec![3], negative_pattern: 1 }));
            out
        };
        assert_eq!(text(123456713, 2), "1,234,567.13");
        assert_eq!(text(-123456714, 2), "-1,234,567.14");
        assert_eq!(text(1, 2), "0.01");
        assert_eq!(text(-1, 2), "-0.01");
        assert_eq!(text(0, 2), "0.00");
        assert_eq!(text(79228162514264337593543950335, 0), "79,228,162,514,264,337,593,543,950,335");
    }

    include!("dotnet_convert_cases.rs");

    #[test]
    fn floats_become_dotnet_decimals_rounded_to_the_scale() {
        for &(bits, precision, scale, expected) in FLOAT_TO_DECIMAL {
            let x = f64::from_bits(bits);
            assert_eq!(float_to_decimal(x, precision, scale), expected, "{x:e} as Decimal({precision}, {scale})");
        }
    }

    #[test]
    fn floats_round_where_system_decimal_ends_then_at_the_scale() {
        // 945001529.969741 is 945001529.96974098682403564453125 exactly. System.Decimal keeps 19 fractional digits,
        // 945001529.9697409868240356445, and Math.Round to 18 breaks that tie to even: …644. One rounding of the exact
        // value to 18 digits would give …645.
        assert_eq!(float_to_decimal(945001529.969741, 38, 18), Some(945_001_529_969_740_986_824_035_644));
        // A float is converted from its exact value, as a double.
        assert_eq!(float_to_decimal(0.1f32 as f64, 38, 27), Some(100_000_001_490_116_119_384_765_625));
    }

    #[test]
    fn decimals_become_the_nearest_float_and_double() {
        for &(mantissa, scale, double_bits, float_bits) in DECIMAL_TO_FLOAT {
            assert_eq!(decimal_to_f64(mantissa, scale).to_bits(), double_bits, "{mantissa}e-{scale} as a double");
            assert_eq!(decimal_to_f32(mantissa, scale).to_bits(), float_bits, "{mantissa}e-{scale} as a float");
        }
    }

    #[test]
    fn a_float_is_rounded_once_from_the_decimal() {
        // Just above the midpoint of 1 and the next float: the nearest double is the midpoint itself, which ties to 1.
        assert_eq!(decimal_to_f32(10_000_000_596_046_447_753_906_250_001, 28), 1.000_000_1f32);
        assert_eq!(decimal_to_f32(16_777_217_000_000_000_000_000_001, 18), 16_777_218.0f32);
    }

    fn convert_column(values: Series, expr: *mut ExprContext) -> PolarsResult<Series> {
        let expr = unsafe { Box::from_raw(expr) }.inner;
        let df = DataFrame::new(values.len(), vec![values.into_column()])?;
        let out = df.lazy().select([expr]).collect()?;
        Ok(out.columns()[0].as_materialized_series().clone())
    }

    fn input(expr: Expr) -> *mut ExprContext {
        Box::into_raw(Box::new(ExprContext { inner: expr }))
    }

    #[test]
    fn decimal_to_float_expression_keeps_nulls_and_has_the_target_type() {
        let decimals = Series::new("a".into(), &[Some(0.1f64), None, Some(-2.5)]).cast(&DataType::Decimal(38, 18)).unwrap();
        for (target, expected) in [(DataType::Float64, [Some(0.1f64), None, Some(-2.5)]), (DataType::Float32, [Some(0.1f32 as f64), None, Some(-2.5)])] {
            let code = crate::datatypes::map_dtype_to_kind(&target) as i32;
            let out = convert_column(decimals.clone(), pl_expr_dotnet_decimal_to_float(input(col("a")), code)).unwrap();
            assert_eq!(out.dtype(), &target);
            assert_eq!(out.name().as_str(), "a");
            let got = out.cast(&DataType::Float64).unwrap();
            assert_eq!((0..got.len()).map(|i| got.f64().unwrap().get(i)).collect::<Vec<_>>(), expected);
        }
        // Anything but a decimal takes the engine's cast.
        let code = crate::datatypes::map_dtype_to_kind(&DataType::Float64) as i32;
        let out = convert_column(Series::new("a".into(), &[3i32]), pl_expr_dotnet_decimal_to_float(input(col("a")), code)).unwrap();
        assert_eq!(out.f64().unwrap().get(0), Some(3.0));
    }

    #[test]
    fn float_to_decimal_expression_keeps_nulls_and_gives_null_on_overflow() {
        let out = convert_column(Series::new("a".into(), &[Some(0.1f64), None, Some(-1.5)]), pl_expr_dotnet_float_to_decimal(input(col("a")), 38, 18)).unwrap();
        assert_eq!(out.dtype(), &DataType::Decimal(38, 18));
        assert_eq!(out.name().as_str(), "a");
        assert_eq!((0..out.len()).map(|i| out.decimal().unwrap().physical().get(i)).collect::<Vec<_>>(), [Some(100_000_000_000_000_006), None, Some(-1_500_000_000_000_000_000)]);
        let floats = convert_column(Series::new("a".into(), &[0.1f32]), pl_expr_dotnet_float_to_decimal(input(col("a")), 38, 18)).unwrap();
        assert_eq!(floats.decimal().unwrap().physical().get(0), Some(100_000_001_490_116_119));
        let out = convert_column(Series::new("a".into(), &[1.0, f64::NAN, f64::INFINITY, 1e20]), pl_expr_dotnet_float_to_decimal(input(col("a")), 38, 18)).unwrap();
        assert_eq!((0..out.len()).map(|i| out.decimal().unwrap().physical().get(i)).collect::<Vec<_>>(), [Some(1_000_000_000_000_000_000), None, None, None]);
        // A literal converts as a column does.
        let out = convert_column(Series::new("b".into(), &[1i32]), pl_expr_dotnet_float_to_decimal(input(lit(0.1f64)), 38, 18)).unwrap();
        assert_eq!(out.decimal().unwrap().physical().get(0), Some(100_000_000_000_000_006));
        // An invalid precision or scale is refused.
        assert!(pl_expr_dotnet_float_to_decimal(input(col("a")), 39, 18).is_null());
        assert!(pl_expr_dotnet_float_to_decimal(input(col("a")), 10, 11).is_null());
    }

    mod format_cases {
        include!("dotnet_format_cases.rs");
    }

    fn symbols(separator: &str, infinity: &str) -> NumberSymbols {
        NumberSymbols {
            negative: "-".into(),
            positive: "+".into(),
            separator: separator.into(),
            nan: "NaN".into(),
            positive_infinity: infinity.into(),
            negative_infinity: format!("-{infinity}"),
        }
    }

    fn formatted(values: Series, symbols: &NumberSymbols) -> Vec<Option<String>> {
        let out = dotnet_float_to_string(values.into_column(), symbols).unwrap();
        let out = out.as_materialized_series().str().unwrap().clone();
        (0..out.len()).map(|i| out.get(i).map(str::to_owned)).collect()
    }

    #[test]
    fn doubles_and_floats_are_written_as_dotnet_writes_them() {
        let (invariant, german) = (symbols(".", "Infinity"), symbols(",", "\u{221E}"));
        let doubles: Vec<f64> = format_cases::DOUBLE_TEXT.iter().map(|&(bits, _, _)| f64::from_bits(bits)).collect();
        let floats: Vec<f32> = format_cases::FLOAT_TEXT.iter().map(|&(bits, _, _)| f32::from_bits(bits)).collect();
        for (symbols, pick) in [(&invariant, 0usize), (&german, 1)] {
            let got = formatted(Series::new("a".into(), &doubles), symbols);
            for (i, &(bits, inv, de)) in format_cases::DOUBLE_TEXT.iter().enumerate() {
                assert_eq!(got[i].as_deref(), Some([inv, de][pick]), "double 0x{bits:016X}");
            }
            let got = formatted(Series::new("a".into(), &floats), symbols);
            for (i, &(bits, inv, de)) in format_cases::FLOAT_TEXT.iter().enumerate() {
                assert_eq!(got[i].as_deref(), Some([inv, de][pick]), "float 0x{bits:08X}");
            }
        }
        let specials = formatted(Series::new("a".into(), &[Some(f64::NAN), Some(f64::INFINITY), Some(f64::NEG_INFINITY), None, Some(-0.0)]), &german);
        assert_eq!(specials, [Some("NaN".into()), Some("\u{221E}".into()), Some("-\u{221E}".into()), None, Some("-0".into())]);
    }
}
