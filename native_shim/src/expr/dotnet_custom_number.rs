//! .NET's custom numeric format strings ("0.00", "#,##0.##", "0000", "0.0%", "0.00;(0.00);'zero'"), parsed by the
//! frontend into sections (DotNetText in Samidare): the digits of a value, rounded as .NET rounds them, laid out by a
//! section's placeholders, grouping, scaling and literal text.
//!
//! .NET 11's rules (probed 2026-12-16): a double is first rounded to 15 significant digits and a float to 7 (the exact
//! binary value, ties to even), a decimal or an integer is exact; then the digits are rounded half away from zero at
//! the section's last fraction placeholder. A negative value takes the second section without a sign, or the first
//! with the culture's negative sign; a value that is zero, or rounds to zero, takes the third section, or the first
//! without a sign, except that with one section alone a double or float keeps the sign of its sign bit (-0.0 is "-0"),
//! but not before an empty text. A section with digit placeholders or a decimal point writes digits ("." as "#").

use std::fmt::Write;

use polars::prelude::*;

use crate::expr::dotnet_convert::{write_grouped, NumberGroups, NumberSymbols};
use crate::types::ExprContext;

/// One section of a custom format: literal text around the digits (the culture's symbols already in it), the least
/// integer digits (placeholders from the first '0' to the decimal point), the least and most fraction digits, whether
/// the integer digits are grouped, the power of ten the value is scaled by (2 per '%', 3 per '‰', -3 per scaling ','),
/// and whether it has any digit placeholder (a section of text alone writes no digits).
#[derive(Clone)]
pub(crate) struct NumberSection {
    pub(crate) prefix: String,
    pub(crate) suffix: String,
    pub(crate) min_integer: usize,
    pub(crate) min_fraction: usize,
    pub(crate) max_fraction: usize,
    pub(crate) grouped: bool,
    pub(crate) scale: i32,
    pub(crate) has_digits: bool,
}

/// A custom format of one to three sections: for positive values, for negative ones, for zero.
pub(crate) struct NumberPattern {
    pub(crate) positive: NumberSection,
    pub(crate) negative: Option<NumberSection>,
    pub(crate) zero: Option<NumberSection>,
}

/// The significant digits of a value (ASCII, no leading or trailing zeros; empty for zero) and the place of its decimal
/// point: the value is 0.d1d2d3... × 10^point.
struct Digits {
    digits: Vec<u8>,
    point: i32,
}

impl Digits {
    fn trim(mut self) -> Self {
        let leading = self.digits.iter().take_while(|&&d| d == b'0').count();
        self.digits.drain(..leading);
        self.point -= leading as i32;
        while self.digits.last() == Some(&b'0') {
            self.digits.pop();
        }
        if self.digits.is_empty() {
            self.point = 0;
        }
        self
    }

    /// The digits of |x| rounded to `significant` digits (the exact binary value, ties to even).
    fn of_float(x: f64, significant: usize, scratch: &mut String) -> Self {
        scratch.clear();
        write!(scratch, "{:.*e}", significant - 1, x.abs()).expect("writing to a String");
        let (mantissa, exponent) = scratch.split_once('e').expect("an exponent");
        let exponent: i32 = exponent.parse().expect("an exponent");
        Digits { digits: mantissa.bytes().filter(|b| b.is_ascii_digit()).collect(), point: exponent + 1 }.trim()
    }

    /// The digits of a double as .NET's custom formats take them: 15 significant digits.
    fn of_double(x: f64, scratch: &mut String) -> Self {
        Digits::of_float(x, 15, scratch)
    }

    /// The digits of a float as .NET's custom formats take them: 7 significant digits.
    fn of_single(x: f32, scratch: &mut String) -> Self {
        Digits::of_float(x as f64, 7, scratch)
    }

    /// The digits of |unscaled| × 10^-scale.
    fn of_unscaled(unscaled: u128, scale: usize) -> Self {
        let digits = unscaled.to_string().into_bytes();
        let point = digits.len() as i32 - scale as i32;
        Digits { digits, point }.trim()
    }

    fn is_zero(&self) -> bool {
        self.digits.is_empty()
    }

    /// The digits scaled by 10^scale and rounded half away from zero to `fraction` places.
    fn rounded(&self, scale: i32, fraction: usize) -> Digits {
        let point = self.point + scale;
        let keep = point + fraction as i32;
        if self.is_zero() || keep < 0 {
            return Digits { digits: Vec::new(), point: 0 };
        }
        let keep = keep as usize;
        let mut digits = self.digits.clone();
        let mut point = point;
        if keep < digits.len() {
            let up = digits[keep] >= b'5';
            digits.truncate(keep);
            if up {
                let mut i = keep;
                loop {
                    if i == 0 {
                        digits.insert(0, b'1');
                        point += 1;
                        break;
                    }
                    i -= 1;
                    if digits[i] == b'9' {
                        digits[i] = b'0';
                    } else {
                        digits[i] += 1;
                        break;
                    }
                }
            }
        }
        Digits { digits, point }.trim()
    }
}

/// Writes rounded digits by a section: its prefix, the integer digits (at least the section's least, grouped if it
/// groups), the fraction (at least its least digits) after the separator when there is one, its suffix.
fn write_section(out: &mut String, scratch: &mut String, value: &Digits, section: &NumberSection, symbols: &NumberSymbols, groups: &NumberGroups) {
    out.push_str(&section.prefix);
    if section.has_digits {
        scratch.clear();
        let (digits, point) = (&value.digits, value.point);
        if point > 0 {
            let whole = (point as usize).min(digits.len());
            scratch.push_str(std::str::from_utf8(&digits[..whole]).expect("ASCII digits"));
            (whole..point as usize).for_each(|_| scratch.push('0'));
        }
        let pad = section.min_integer.saturating_sub(scratch.len());
        if pad > 0 {
            scratch.insert_str(0, &"0".repeat(pad));
        }
        if section.grouped {
            write_grouped(out, scratch, groups);
        } else {
            out.push_str(scratch);
        }
        scratch.clear();
        if point < 0 {
            (0..-point).for_each(|_| scratch.push('0'));
        }
        let start = point.max(0) as usize;
        if start < digits.len() {
            scratch.push_str(std::str::from_utf8(&digits[start..]).expect("ASCII digits"));
        }
        while scratch.len() < section.min_fraction {
            scratch.push('0');
        }
        if !scratch.is_empty() {
            out.push_str(&symbols.separator);
            out.push_str(scratch);
        }
    }
    out.push_str(&section.suffix);
}

/// Writes a value's digits by the pattern (the module's rules), `negative` its sign (a float's sign bit), `floating`
/// whether it is a double or float.
fn write_number(out: &mut String, scratch: &mut String, value: &Digits, negative: bool, floating: bool, pattern: &NumberPattern, symbols: &NumberSymbols, groups: &NumberGroups) {
    let single = pattern.negative.is_none() && pattern.zero.is_none();
    let (mut section, mut signed) = match (value.is_zero(), negative, &pattern.zero, &pattern.negative) {
        (true, _, Some(zero), _) => (zero, false),
        (true, _, None, _) => (&pattern.positive, negative && floating && single),
        (false, true, _, Some(negative_section)) => (negative_section, false),
        (false, true, _, None) => (&pattern.positive, true),
        (false, false, _, _) => (&pattern.positive, false),
    };
    let rounded = value.rounded(section.scale, section.max_fraction);
    // A value that rounds to zero is signed only before text; any other before nothing too (";" writes "-" for -5).
    let mut signed_when_empty = signed && !rounded.is_zero();
    if rounded.is_zero() && !value.is_zero() {
        match &pattern.zero {
            Some(zero) => {
                section = zero;
                signed = false;
            }
            None => {
                section = &pattern.positive;
                signed = negative && floating && single;
            }
        }
        // The zero the first rounding gave is written by the other section, not the value rounded again by it.
        signed_when_empty = false;
    }
    let start = out.len();
    write_section(out, scratch, &rounded, section, symbols, groups);
    if signed && (out.len() > start || signed_when_empty) {
        out.insert_str(start, &symbols.negative);
    }
}

/// A numeric column as .NET's ToString(custom format) writes each value; null stays null. NaN and the infinities are
/// the culture's symbols, as .NET writes them whatever the format.
fn dotnet_custom_number(c: Column, pattern: &NumberPattern, symbols: &NumberSymbols, groups: &NumberGroups) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let (mut scratch, mut text) = (String::new(), String::new());
    let mut float = |x: f64, single: bool, out: &mut String| {
        if x.is_nan() {
            out.push_str(&symbols.nan)
        } else if x.is_infinite() {
            out.push_str(if x > 0.0 { &symbols.positive_infinity } else { &symbols.negative_infinity })
        } else {
            let digits = if single { Digits::of_single(x as f32, &mut scratch) } else { Digits::of_double(x, &mut scratch) };
            write_number(out, &mut text, &digits, x.is_sign_negative(), true, pattern, symbols, groups)
        }
    };
    let ca: StringChunked = match s.dtype() {
        DataType::Float64 => s.f64()?.apply_into_string_amortized(|x: f64, out: &mut String| float(x, false, out)),
        DataType::Float32 => s.f32()?.apply_into_string_amortized(|x: f32, out: &mut String| float(x as f64, true, out)),
        DataType::Decimal(_, scale) => {
            let scale = *scale;
            s.decimal()?.physical().apply_into_string_amortized(|v: i128, out: &mut String| {
                write_number(out, &mut text, &Digits::of_unscaled(v.unsigned_abs(), scale), v < 0, false, pattern, symbols, groups)
            })
        }
        DataType::UInt64 | DataType::UInt32 | DataType::UInt16 | DataType::UInt8 => {
            s.cast(&DataType::UInt64)?.u64()?.apply_into_string_amortized(|v: u64, out: &mut String| {
                write_number(out, &mut text, &Digits::of_unscaled(v as u128, 0), false, false, pattern, symbols, groups)
            })
        }
        DataType::Int64 | DataType::Int32 | DataType::Int16 | DataType::Int8 => {
            s.cast(&DataType::Int64)?.i64()?.apply_into_string_amortized(|v: i64, out: &mut String| {
                write_number(out, &mut text, &Digits::of_unscaled(v.unsigned_abs() as u128, 0), v < 0, false, pattern, symbols, groups)
            })
        }
        other => polars_bail!(ComputeError: ".NET custom numeric formats take numbers, not {}", other),
    };
    Ok(ca.into_series().with_name(s.name().clone()).into_column())
}

/// A numeric expression as .NET's ToString(custom format) of each value. The sections' texts (prefix, suffix of the
/// positive, negative and zero sections) are the UTF-8 bytes at `texts`, `text_lengths` (6) long each; `numbers` holds 7
/// for each section: present, least integer digits, least and most fraction digits, grouped, scale, has digits. The
/// culture's negative sign, decimal and group separators, group sizes, NaN and infinities are UTF-8 C strings.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_custom_number(
    expr_ptr: *mut ExprContext,
    texts: *const u8,
    text_lengths: *const i32,
    numbers: *const i32,
    negative: *const std::os::raw::c_char,
    separator: *const std::os::raw::c_char,
    nan: *const std::os::raw::c_char,
    positive_infinity: *const std::os::raw::c_char,
    negative_infinity: *const std::os::raw::c_char,
    group_separator: *const std::os::raw::c_char,
    group_sizes: *const i32,
    group_sizes_len: usize,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let text = |p: *const std::os::raw::c_char| {
            crate::utils::ptr_to_str(p).map(str::to_owned).map_err(|e| polars_err!(ComputeError: "a culture symbol is not UTF-8: {}", e))
        };
        let lengths = unsafe { std::slice::from_raw_parts(text_lengths, 6) };
        polars_ensure!(lengths.iter().all(|&n| n >= 0), ComputeError: "negative text lengths {:?}", lengths);
        let total: usize = lengths.iter().map(|&n| n as usize).sum();
        let bytes = if total == 0 { &[][..] } else { unsafe { std::slice::from_raw_parts(texts, total) } };
        let mut pieces = Vec::with_capacity(6);
        let mut at = 0;
        for &n in lengths {
            let piece = std::str::from_utf8(&bytes[at..at + n as usize]).map_err(|e| polars_err!(ComputeError: "a format's text is not UTF-8: {}", e))?;
            pieces.push(piece.to_owned());
            at += n as usize;
        }
        let numbers = unsafe { std::slice::from_raw_parts(numbers, 21) };
        let section = |i: usize| -> PolarsResult<Option<NumberSection>> {
            let n = &numbers[i * 7..i * 7 + 7];
            if n[0] == 0 {
                return Ok(None);
            }
            polars_ensure!(n[1] >= 0 && n[2] >= 0 && n[3] >= n[2], ComputeError: "a custom numeric format section {:?}", n);
            Ok(Some(NumberSection {
                prefix: pieces[i * 2].clone(),
                suffix: pieces[i * 2 + 1].clone(),
                min_integer: n[1] as usize,
                min_fraction: n[2] as usize,
                max_fraction: n[3] as usize,
                grouped: n[4] != 0,
                scale: n[5],
                has_digits: n[6] != 0,
            }))
        };
        let positive = section(0)?.ok_or_else(|| polars_err!(ComputeError: "a custom numeric format has no first section"))?;
        let pattern = std::sync::Arc::new(NumberPattern { positive, negative: section(1)?, zero: section(2)? });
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
        let groups = std::sync::Arc::new(NumberGroups { separator: text(group_separator)?, sizes: sizes.iter().map(|&n| n as usize).collect(), negative_pattern: 1 });
        let function = move |c: Column| dotnet_custom_number(c, &pattern, &symbols, &groups);
        let output_map = |_input_schema: &Schema, input_field: &Field| Ok(Field::new(input_field.name().clone(), DataType::String));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn symbols() -> NumberSymbols {
        NumberSymbols {
            negative: "-".into(),
            positive: "+".into(),
            separator: ".".into(),
            nan: "NaN".into(),
            positive_infinity: "Infinity".into(),
            negative_infinity: "-Infinity".into(),
        }
    }

    fn groups() -> NumberGroups {
        NumberGroups { separator: ",".into(), sizes: vec![3], negative_pattern: 1 }
    }

    /// A section as the frontend parses the simple formats the tests use: placeholders, one '.', ',' between integer
    /// placeholders (grouping) or before the point or the end (scaling), '%', and text before and after.
    fn section(format: &str) -> NumberSection {
        let (mut prefix, mut suffix) = (String::new(), String::new());
        let (mut integer, mut first_zero, mut fraction, mut min_fraction, mut in_fraction, mut grouped, mut scale, mut commas, mut digits) =
            (0, None, 0, 0, false, false, 0, 0, false);
        for c in format.chars() {
            match c {
                '0' | '#' if !in_fraction => {
                    if commas > 0 && integer > 0 {
                        grouped = true;
                    }
                    commas = 0;
                    if c == '0' && first_zero.is_none() {
                        first_zero = Some(integer);
                    }
                    integer += 1;
                    digits = true;
                }
                '0' | '#' => {
                    fraction += 1;
                    if c == '0' {
                        min_fraction = fraction;
                    }
                    digits = true;
                }
                '.' => {
                    scale -= 3 * commas;
                    commas = 0;
                    in_fraction = true;
                    digits = true;
                }
                ',' if !in_fraction => commas += 1,
                '%' => {
                    scale += 2;
                    if digits { suffix.push('%') } else { prefix.push('%') }
                }
                other => {
                    if digits { suffix.push(other) } else { prefix.push(other) }
                }
            }
        }
        if integer > 0 {
            scale -= 3 * commas;
        }
        NumberSection {
            prefix,
            suffix,
            min_integer: first_zero.map_or(0, |z| integer - z),
            min_fraction,
            max_fraction: fraction,
            grouped,
            scale,
            has_digits: digits,
        }
    }

    fn pattern(format: &str) -> NumberPattern {
        let mut sections = format.split(';');
        let positive = section(sections.next().unwrap());
        let negative = sections.next().filter(|s| !s.is_empty()).map(section);
        let zero = sections.next().filter(|s| !s.is_empty()).map(section);
        NumberPattern { positive, negative, zero }
    }

    fn float(x: f64, format: &str) -> String {
        let (mut out, mut scratch, mut text) = (String::new(), String::new(), String::new());
        let digits = Digits::of_double(x, &mut scratch);
        write_number(&mut out, &mut text, &digits, x.is_sign_negative(), true, &pattern(format), &symbols(), &groups());
        out
    }

    fn decimal(unscaled: i128, scale: usize, format: &str) -> String {
        let (mut out, mut text) = (String::new(), String::new());
        write_number(&mut out, &mut text, &Digits::of_unscaled(unscaled.unsigned_abs(), scale), unscaled < 0, false, &pattern(format), &symbols(), &groups());
        out
    }

    // .NET 11's text of each under the invariant culture (probe, 2026-12-16).
    #[test]
    fn doubles_round_at_fifteen_digits_then_half_away() {
        let values = [2.675, 1.005, 0.125, 0.5, 1.5, 2.5, -0.4, -0.0, -0.001, 0.0, 1e15 + 0.3, 123456789.123456789, 0.1 + 0.2, 1234567.891, 9.995, 0.045, 1.0 / 3.0];
        let cases: [(&str, [&str; 17]); 9] = [
            ("0.00", ["2.68", "1.01", "0.13", "0.50", "1.50", "2.50", "-0.40", "-0.00", "-0.00", "0.00", "1000000000000000.00", "123456789.12", "0.30", "1234567.89", "10.00", "0.05", "0.33"]),
            ("0", ["3", "1", "0", "1", "2", "3", "-0", "-0", "-0", "0", "1000000000000000", "123456789", "0", "1234568", "10", "0", "0"]),
            ("#,##0.00", ["2.68", "1.01", "0.13", "0.50", "1.50", "2.50", "-0.40", "-0.00", "-0.00", "0.00", "1,000,000,000,000,000.00", "123,456,789.12", "0.30", "1,234,567.89", "10.00", "0.05", "0.33"]),
            ("#.##", ["2.68", "1.01", ".13", ".5", "1.5", "2.5", "-.4", "", "", "", "1000000000000000", "123456789.12", ".3", "1234567.89", "10", ".05", ".33"]),
            ("00.0#", ["02.68", "01.01", "00.13", "00.5", "01.5", "02.5", "-00.4", "-00.0", "-00.0", "00.0", "1000000000000000.0", "123456789.12", "00.3", "1234567.89", "10.0", "00.05", "00.33"]),
            ("0,.00", ["0.00", "0.00", "0.00", "0.00", "0.00", "0.00", "-0.00", "-0.00", "-0.00", "0.00", "1000000000000.00", "123456.79", "0.00", "1234.57", "0.01", "0.00", "0.00"]),
            ("0.0%", ["267.5%", "100.5%", "12.5%", "50.0%", "150.0%", "250.0%", "-40.0%", "-0.0%", "-0.1%", "0.0%", "100000000000000000.0%", "12345678912.3%", "30.0%", "123456789.1%", "999.5%", "4.5%", "33.3%"]),
            ("0.00;(0.00)", ["2.68", "1.01", "0.13", "0.50", "1.50", "2.50", "(0.40)", "0.00", "0.00", "0.00", "1000000000000000.00", "123456789.12", "0.30", "1234567.89", "10.00", "0.05", "0.33"]),
            ("0;-0;zero", ["3", "1", "zero", "1", "2", "3", "zero", "zero", "zero", "zero", "1000000000000000", "123456789", "zero", "1234568", "10", "zero", "zero"]),
        ];
        for (format, expected) in cases {
            for (x, text) in values.iter().zip(expected) {
                assert_eq!(float(*x, format), text, "{x}.ToString(\"{format}\")");
            }
        }
        // Ties at the fifteenth digit go to even; digits past it are zeros.
        assert_eq!(float(100000000000000.5, "0"), "100000000000000");
        assert_eq!(float(100000000000001.5, "0"), "100000000000002");
        assert_eq!(float(1125899906842624.5, "0.0"), "1125899906842620.0");
        assert_eq!(float(123456789.123456789, "0.000000000"), "123456789.123457000");
        // A sign before text, none before nothing.
        assert_eq!(float(-0.4, "x#"), "-x");
        assert_eq!(float(-0.4, "#"), "");
        assert_eq!(float(-1.5, "(0)"), "-(2)");
        assert_eq!(float(-0.4, "0;;z"), "z");
        assert_eq!(float(-1.5, "0;;z"), "-2");
        assert_eq!(float(0.125, "+0;-0"), "+0");
        assert_eq!(float(-0.4, "+0;-0"), "+0");
        assert_eq!(float(1234567.891, "#,##0,"), "1,235");
        // Text alone, a point alone, empty sections.
        assert_eq!(float(-0.4, "abc"), "-abc");
        assert_eq!(float(-5.5, "x."), "-x6");
        assert_eq!(float(0.4, "x."), "x");
        assert_eq!(float(-5.5, ";"), "-");
        assert_eq!(float(-0.4, ";"), "");
        assert_eq!(float(-5.5, ";;0"), "-");
        assert_eq!(float(0.4, ";;0"), "0");
        assert_eq!(float(-5.5, "x;;z"), "-x");
        assert_eq!(float(-0.4, "x;;z"), "z");
        // A negative value the second section rounds to zero is that zero in the first, not rounded again by it.
        assert_eq!(float(-0.02, "00.00;-#,##0"), "00.00");
        assert_eq!(float(-0.25, "0.00‰;#"), "0.00‰");
    }

    #[test]
    fn decimals_are_exact_and_lose_the_sign_of_zero() {
        assert_eq!(decimal(2675, 3, "0.00"), "2.68");
        assert_eq!(decimal(-1, 3, "0.00"), "0.00");
        assert_eq!(decimal(-4, 1, "0"), "0");
        assert_eq!(decimal(-4, 1, "x#"), "x");
        assert_eq!(decimal(-4, 2, "0%"), "-4%");
        assert_eq!(decimal(-150, 2, "0.00;(0.00)"), "(1.50)");
        assert_eq!(decimal(79228162514264337593543950335, 0, "0,,"), "79228162514264337593544");
        assert_eq!(decimal(123400, 4, "0.##"), "12.34");
        assert_eq!(decimal(-4, 0, "00000"), "-00004");
        assert_eq!(decimal(1234567, 0, "#,#"), "1,234,567");
        assert_eq!(decimal(0, 0, "#,#"), "");
        assert_eq!(decimal(-4, 1, "abc"), "abc");
        assert_eq!(decimal(-4, 1, "%"), "-%");
    }

    #[test]
    fn floats_round_at_seven_digits() {
        let (mut out, mut scratch, mut text) = (String::new(), String::new(), String::new());
        for (x, format, expected) in [(16777217f32, "0.00", "16777220.00"), (1.15f32, "0.0", "1.2"), (2.675f32, "0.00", "2.68"), (0.3f32, "0.0000000000", "0.3000000000")] {
            out.clear();
            let digits = Digits::of_single(x, &mut scratch);
            write_number(&mut out, &mut text, &digits, x.is_sign_negative(), true, &pattern(format), &symbols(), &groups());
            assert_eq!(out, expected, "{x}f.ToString(\"{format}\")");
        }
    }
}
