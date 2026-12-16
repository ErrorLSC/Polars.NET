//! .NET semantics of single values the engine has no expression for: the UTF-16 code of a character and the character of
//! a code (a .NET char is one UTF-16 unit, stored as text of one character), String.CompareOrdinal's value, the sign bit
//! of a floating value, and the C runtime's log10, log2 and inverse hyperbolic functions, which .NET's Math calls (the
//! engine's log of a base is ln x / ln base, a unit in the last place off).

use polars::prelude::*;

use crate::expr::dotnet_case_fold::ORDINAL_FOLD;
use crate::expr::expr::broadcast_len;
use crate::types::ExprContext;

unsafe extern "C" {
    fn asinh(x: f64) -> f64;
    fn acosh(x: f64) -> f64;
    fn atanh(x: f64) -> f64;
}

/// A text literal of `len` UTF-8 bytes, which may hold NUL characters (a C string ends at the first).
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_lit_str_utf8(ptr: *const u8, len: usize) -> *mut ExprContext {
    ffi_try!({
        let bytes = if len == 0 { &[][..] } else { unsafe { std::slice::from_raw_parts(ptr, len) } };
        let text = std::str::from_utf8(bytes).map_err(|e| polars_err!(ComputeError: "a text literal is not UTF-8: {}", e))?;
        Ok(Box::into_raw(Box::new(ExprContext { inner: lit(text) })))
    })
}

/// `(int)c` of a .NET char stored as text: the first UTF-16 unit of each text (the high surrogate of a character beyond
/// the Basic Multilingual Plane); null for null and for the empty text.
fn char_code(c: Column) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let ca: Int32Chunked = s.str()?.iter().map(|text| text.and_then(|t| t.encode_utf16().next()).map(|unit| unit as i32)).collect();
    Ok(ca.into_series().with_name(s.name().clone()).into_column())
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_char_code(expr_ptr: *mut ExprContext) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let output = |_: &Schema, field: &Field| Ok(Field::new(field.name().clone(), DataType::Int32));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(char_code, output) })))
    })
}

/// `x.ToString("X")` (or `"x"`) of an integer column: .NET's hexadecimal digits without leading zeros (one at least), a
/// negative value as its two's complement in its type's width (-1 of an Int32 is FFFFFFFF, of an SByte FF); the caller
/// pads to a format's width. Null for null.
fn integer_hex(c: Column, upper: bool) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let mask: u64 = match s.dtype() {
        DataType::Int8 | DataType::UInt8 => 0xFF,
        DataType::Int16 | DataType::UInt16 => 0xFFFF,
        DataType::Int32 | DataType::UInt32 => 0xFFFF_FFFF,
        DataType::Int64 | DataType::UInt64 => u64::MAX,
        other => polars_bail!(ComputeError: "the hexadecimal text of {} is not defined", other),
    };
    let hex = |v: u64| if upper { format!("{:X}", v & mask) } else { format!("{:x}", v & mask) };
    let ca: StringChunked = if s.dtype().is_unsigned_integer() {
        s.cast(&DataType::UInt64)?.u64()?.iter().map(|v| v.map(hex)).collect()
    } else {
        s.cast(&DataType::Int64)?.i64()?.iter().map(|v| v.map(|v| hex(v as u64))).collect()
    };
    Ok(ca.into_series().with_name(s.name().clone()).into_column())
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_integer_hex(expr_ptr: *mut ExprContext, upper: bool) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let output = |_: &Schema, field: &Field| Ok(Field::new(field.name().clone(), DataType::String));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(move |c| integer_hex(c, upper), output) })))
    })
}

/// `(char)n` of a code from 0 to 65535: the text of that one character. A surrogate alone is no text: it is U+FFFD, as
/// .NET's UTF-8 encoding writes it to a column. Null for null and for codes outside a char's range (the caller wraps or
/// checks first).
fn char_of_code(c: Column) -> PolarsResult<Column> {
    let s = c.as_materialized_series().cast(&DataType::Int64)?;
    let mut buffer = [0u8; 4];
    let ca: StringChunked = s
        .i64()?
        .iter()
        .map(|code| {
            code.filter(|n| (0..=0xFFFF).contains(n)).map(|n| {
                let ch = char::from_u32(n as u32).unwrap_or('\u{FFFD}');
                ch.encode_utf8(&mut buffer).to_owned()
            })
        })
        .collect();
    Ok(ca.into_series().with_name(s.name().clone()).into_column())
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_char_of_code(expr_ptr: *mut ExprContext) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let output = |_: &Schema, field: &Field| Ok(Field::new(field.name().clone(), DataType::String));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(char_of_code, output) })))
    })
}

/// String.CompareOrdinal(a, b) (and String.Compare with StringComparison.Ordinal) as .NET computes it, over UTF-16 units:
/// null before any text, 0 for two nulls. Where the first units differ, their difference, the empty text's being its
/// terminating NUL ("" against "a" is -97); where the shorter text has one unit, the second units' difference the same
/// way ("a" against "ab" is -98); else the difference of the first units that differ, or of the lengths.
fn compare_ordinal_value(a: Option<&str>, b: Option<&str>) -> i32 {
    let (a, b) = match (a, b) {
        (None, None) => return 0,
        (None, Some(_)) => return -1,
        (Some(_), None) => return 1,
        (Some(a), Some(b)) => (a.encode_utf16().collect::<Vec<u16>>(), b.encode_utf16().collect::<Vec<u16>>()),
    };
    let unit = |text: &[u16], i: usize| text.get(i).copied().unwrap_or(0) as i32;
    if unit(&a, 0) != unit(&b, 0) {
        return unit(&a, 0) - unit(&b, 0);
    }
    let shorter = a.len().min(b.len());
    if shorter == 1 && unit(&a, 1) != unit(&b, 1) {
        return unit(&a, 1) - unit(&b, 1);
    }
    match (0..shorter).find(|&i| a[i] != b[i]) {
        Some(i) => a[i] as i32 - b[i] as i32,
        None => a.len() as i32 - b.len() as i32,
    }
}

fn compare_ordinal(cols: &mut [Column]) -> PolarsResult<Column> {
    let len = broadcast_len(&cols[..2]);
    let broadcast = |c: &Column| -> Series {
        let s = c.as_materialized_series();
        if s.len() == 1 && len != 1 { s.new_from_index(0, len) } else { s.clone() }
    };
    let (a, b) = (broadcast(&cols[0]), broadcast(&cols[1]));
    let ca: Int32Chunked = a.str()?.iter().zip(b.str()?.iter()).map(|(x, y)| Some(compare_ordinal_value(x, y))).collect();
    Ok(ca.into_series().with_name(cols[0].name().clone()).into_column())
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_compare_ordinal(left_ptr: *mut ExprContext, right_ptr: *mut ExprContext) -> *mut ExprContext {
    ffi_try!({
        let left = unsafe { Box::from_raw(left_ptr) }.inner;
        let right = unsafe { Box::from_raw(right_ptr) }.inner;
        let new_expr = left.map_many(
            compare_ordinal,
            &[right],
            |_: &Schema, fields: &[Field]| Ok(Field::new(fields[0].name().clone(), DataType::Int32)),
        );
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

/// A character as .NET's OrdinalIgnoreCase compares it: its invariant upper case, U+017F kept (see dotnet_case_fold.rs).
/// A fold keeps a character's plane: the text keeps its length in characters and in UTF-16 units.
fn ordinal_fold(c: char) -> char {
    if c.is_ascii() {
        return c.to_ascii_uppercase();
    }
    match ORDINAL_FOLD.binary_search_by_key(&(c as u32), |&(from, _)| from) {
        Ok(i) => char::from_u32(ORDINAL_FOLD[i].1).unwrap_or(c),
        Err(_) => c,
    }
}

/// Texts folded as OrdinalIgnoreCase compares them: two texts equal ignoring case fold to the same text, and one starts
/// with, ends with or holds another, at the same place, when their folds do. Null for null.
fn fold_ordinal(c: Column) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let ca: StringChunked = s.str()?.iter().map(|t| t.map(|t| t.chars().map(ordinal_fold).collect::<String>())).collect();
    Ok(ca.into_series().with_name(s.name().clone()).into_column())
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_fold_ordinal(expr_ptr: *mut ExprContext) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let output = |_: &Schema, field: &Field| Ok(Field::new(field.name().clone(), DataType::String));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(fold_ordinal, output) })))
    })
}

/// String.Compare(a, b, OrdinalIgnoreCase) as .NET 11 gives it (probed): at the first character whose folds differ,
/// their difference when both are of the Basic Multilingual Plane or both beyond it, else -1 or 1 by code point; when
/// one text starts the other, the difference of their lengths in UTF-16 units. Null before any text.
fn compare_ordinal_ignore_case_value(a: Option<&str>, b: Option<&str>) -> i32 {
    let (a, b) = match (a, b) {
        (None, None) => return 0,
        (None, Some(_)) => return -1,
        (Some(_), None) => return 1,
        (Some(a), Some(b)) => (a, b),
    };
    for (p, q) in a.chars().zip(b.chars()) {
        let (p, q) = (ordinal_fold(p) as i32, ordinal_fold(q) as i32);
        if p != q {
            return if (p < 0x10000) == (q < 0x10000) { p - q } else if p < q { -1 } else { 1 };
        }
    }
    a.encode_utf16().count() as i32 - b.encode_utf16().count() as i32
}

fn compare_ordinal_ignore_case(cols: &mut [Column]) -> PolarsResult<Column> {
    let len = broadcast_len(&cols[..2]);
    let broadcast = |c: &Column| -> Series {
        let s = c.as_materialized_series();
        if s.len() == 1 && len != 1 { s.new_from_index(0, len) } else { s.clone() }
    };
    let (a, b) = (broadcast(&cols[0]), broadcast(&cols[1]));
    let ca: Int32Chunked = a.str()?.iter().zip(b.str()?.iter()).map(|(x, y)| Some(compare_ordinal_ignore_case_value(x, y))).collect();
    Ok(ca.into_series().with_name(cols[0].name().clone()).into_column())
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_compare_ordinal_ignore_case(left_ptr: *mut ExprContext, right_ptr: *mut ExprContext) -> *mut ExprContext {
    ffi_try!({
        let left = unsafe { Box::from_raw(left_ptr) }.inner;
        let right = unsafe { Box::from_raw(right_ptr) }.inner;
        let new_expr = left.map_many(
            compare_ordinal_ignore_case,
            &[right],
            |_: &Schema, fields: &[Field]| Ok(Field::new(fields[0].name().clone(), DataType::Int32)),
        );
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

/// Whether the sign bit of a floating value is set (double.IsNegative: -0.0 and a negative NaN too); null for null.
fn sign_bit(c: Column) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let ca: BooleanChunked = match s.dtype() {
        DataType::Float32 => s.f32()?.apply_nonnull_values_generic(DataType::Boolean, |x: f32| x.is_sign_negative()),
        DataType::Float64 => s.f64()?.apply_nonnull_values_generic(DataType::Boolean, |x: f64| x.is_sign_negative()),
        other => polars_bail!(ComputeError: "the sign bit is of Float32 or Float64, not {}", other),
    };
    Ok(ca.into_series().with_name(s.name().clone()).into_column())
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_sign_bit(expr_ptr: *mut ExprContext) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let output = |_: &Schema, field: &Field| Ok(Field::new(field.name().clone(), DataType::Boolean));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(sign_bit, output) })))
    })
}

/// Math.Log10, Log2, Asinh, Acosh and Atanh of a double (`op` 0 to 4), by the C runtime's functions as .NET calls them.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_math(expr_ptr: *mut ExprContext, op: i32) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let f: fn(f64) -> f64 = match op {
            0 => f64::log10,
            1 => f64::log2,
            2 => |x| unsafe { asinh(x) },
            3 => |x| unsafe { acosh(x) },
            4 => |x| unsafe { atanh(x) },
            other => polars_bail!(ComputeError: "no .NET math function {}", other),
        };
        let function = move |c: Column| -> PolarsResult<Column> {
            let s = c.as_materialized_series().cast(&DataType::Float64)?;
            let ca: Float64Chunked = s.f64()?.apply_values(f);
            Ok(ca.into_series().with_name(s.name().clone()).into_column())
        };
        let output = |_: &Schema, field: &Field| Ok(Field::new(field.name().clone(), DataType::Float64));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output) })))
    })
}

/// The days since 1970-01-01 of a proleptic Gregorian date (civil-from-days inverse, exact for every year).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `new DateOnly(year, month, day)` of each row: the date, null where .NET throws (a year outside 1 to 9999, a month
/// outside 1 to 12, a day the month lacks) or a part is null. Each part is read once: written out as engine
/// arithmetic, the parts repeated a dozen times each, and nested dates grew the plan beyond memory.
fn date_from_parts(cols: &mut [Column]) -> PolarsResult<Column> {
    let len = broadcast_len(cols.iter());
    let part = |c: &Column| -> PolarsResult<Series> {
        let s = c.as_materialized_series().cast(&DataType::Int64)?;
        Ok(if s.len() == 1 && len != 1 { s.new_from_index(0, len) } else { s })
    };
    let (years, months, days) = (part(&cols[0])?, part(&cols[1])?, part(&cols[2])?);
    let leap = |y: i64| (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let ca: Int32Chunked = years
        .i64()?
        .iter()
        .zip(months.i64()?.iter())
        .zip(days.i64()?.iter())
        .map(|((y, m), d)| {
            let (y, m, d) = (y?, m?, d?);
            if !(1..=9999).contains(&y) || !(1..=12).contains(&m) {
                return None;
            }
            let length = match m {
                2 if leap(y) => 29,
                2 => 28,
                4 | 6 | 9 | 11 => 30,
                _ => 31,
            };
            (1..=length).contains(&d).then(|| days_from_civil(y, m, d) as i32)
        })
        .collect();
    ca.into_series().with_name(cols[0].name().clone()).cast(&DataType::Date).map(Column::from)
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_date_from_parts(year_ptr: *mut ExprContext, month_ptr: *mut ExprContext, day_ptr: *mut ExprContext) -> *mut ExprContext {
    ffi_try!({
        let year = unsafe { Box::from_raw(year_ptr) }.inner;
        let month = unsafe { Box::from_raw(month_ptr) }.inner;
        let day = unsafe { Box::from_raw(day_ptr) }.inner;
        let new_expr = year.map_many(date_from_parts, &[month, day], |_: &Schema, fields: &[Field]| Ok(Field::new(fields[0].name().clone(), DataType::Date)));
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
