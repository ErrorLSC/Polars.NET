use polars::{chunked_array::cast::CastOptions, prelude::*, series::ops::NullBehavior, sql::sql_expr};
use polars_plan::plans::AExprSorted;
use std::{ffi::CStr, os::raw::{c_char, c_int}, slice::from_raw_parts};
use crate::{types::{DataTypeContext, DataTypeExprContext, ExprContext, SeriesContext}, utils::{parse_closed_interval, parse_closed_window, ptr_to_opt_pl_str_vec}};
use std::ops::{Add, Sub, Mul, Div, Rem, Neg};
use crate::utils::{consume_exprs_array, ptr_to_str};

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_free(ptr: *mut ExprContext) {
    ffi_try_void!({
        if !ptr.is_null() {
            unsafe { let _ = Box::from_raw(ptr); }
        }
        Ok(())
    })
}
// ==========================================
// Marcos
// ==========================================
/// Literal Constructor
/// like: fn pl_expr_lit_i32(val: i32) -> *mut ExprContext
macro_rules! gen_lit_ctor {
    ($func_name:ident, $input_type:ty) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $func_name(val: $input_type) -> *mut ExprContext {
            ffi_try!({
                let expr = lit(val);
                Ok(Box::into_raw(Box::new(ExprContext { inner: expr })))
            })
        }
    };
}

/// String Constructor
/// like: fn pl_expr_col(ptr: *const c_char) -> *mut ExprContext
macro_rules! gen_str_ctor {
    ($func_name:ident, $polars_func:ident) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $func_name(ptr: *const c_char) -> *mut ExprContext {
            ffi_try!({
                let s = ptr_to_str(ptr).unwrap();
                let expr = $polars_func(s); 
                Ok(Box::into_raw(Box::new(ExprContext { inner: expr })))
            })
        }
    };
}

/// Unary Operator
/// like: fn pl_expr_sum(ptr: *mut ExprContext) -> *mut ExprContext
macro_rules! gen_unary_op {
    ($func_name:ident, $method:ident) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $func_name(ptr: *mut ExprContext) -> *mut ExprContext {
            ffi_try!({
                let ctx = unsafe { Box::from_raw(ptr) };
                let new_expr = ctx.inner.$method(); 
                Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
            })
        }
    };
}

macro_rules! gen_unary_op_arg_bool {
    ($func_name:ident, $method:ident) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $func_name(ptr: *mut ExprContext, param: bool) -> *mut ExprContext {
            ffi_try!({
                let ctx = unsafe { Box::from_raw(ptr) };
                let new_expr = ctx.inner.$method(param); 
                Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
            })
        }
    };
}

macro_rules! gen_unary_op_u8 {
    ($func_name:ident, $method:ident) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $func_name(ptr: *mut ExprContext, param: u8) -> *mut ExprContext {
            ffi_try!({
                let ctx = unsafe { Box::from_raw(ptr) };
                let new_expr = ctx.inner.$method(param); 
                Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
            })
        }
    };
}

/// Binary Operator
/// like: fn pl_expr_eq(left: *mut, right: *mut) -> *mut
#[macro_export]
macro_rules! gen_binary_op {
    ($func_name:ident, $method:ident) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $func_name(left_ptr: *mut ExprContext, right_ptr: *mut ExprContext) -> *mut ExprContext {
            ffi_try!({
                let left = unsafe { Box::from_raw(left_ptr) };
                let right = unsafe { Box::from_raw(right_ptr) };
                
                let new_expr = left.inner.$method(right.inner);
                
                Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
            })
        }
    };
}

/// Namespace Unary
/// for .dt().year(), .str().to_uppercase(), etc.
#[macro_export]
macro_rules! gen_namespace_unary {
    ($func_name:ident, $ns:ident, $method:ident) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $func_name(ptr: *mut ExprContext) -> *mut ExprContext {
            ffi_try!({
                let ctx = unsafe { Box::from_raw(ptr) };
                let new_expr = ctx.inner.$ns().$method();
                Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
            })
        }
    };
}
/// RollingWindow
fn parse_fixed_window_size(s: &str) -> PolarsResult<usize> {
    // remove "i" suffix
    let clean_s = s.trim().trim_end_matches('i');
    clean_s.parse::<usize>().map_err(|_| {
        PolarsError::ComputeError(format!("Invalid fixed window size: '{}'. For time-based windows (e.g. '3d'), use rolling_by.", s).into())
    })
}
macro_rules! gen_rolling_op {
    ($func_name:ident, $method:ident) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $func_name(
            expr_ptr: *mut ExprContext,
            window_size_ptr: *const c_char,
            min_periods: usize,
            weights_ptr: *const f64, 
            weights_len: usize,      
            center: bool             
        ) -> *mut ExprContext {
            ffi_try!({
                let ctx = unsafe { Box::from_raw(expr_ptr) };
                let window_size_str = ptr_to_str(window_size_ptr).unwrap();

                // Parse size
                let window_size = parse_fixed_window_size(window_size_str)?;

                // Parse weights (Handle null ptr)
                let weights = if !weights_ptr.is_null() && weights_len > 0 {
                    let slice = unsafe { std::slice::from_raw_parts(weights_ptr, weights_len) };
                    Some(slice.to_vec())
                } else {
                    None
                };

                // Build Fixed Window Options
                let options = RollingOptionsFixedWindow {
                    window_size,
                    min_samples: min_periods, 
                    weights,    
                    center,     
                    fn_params: None,
                };

                // Call expr.rolling_mean(options)
                let new_expr = ctx.inner.$method(options);
                
                Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
            })
        }
    };
}

macro_rules! gen_rolling_by_op {
    ($func_name:ident, $method:ident) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $func_name(
            expr_ptr: *mut ExprContext,
            window_size_ptr: *const c_char,
            min_periods: usize,
            by_ptr: *mut ExprContext,       
            closed: u8  
        ) -> *mut ExprContext {
            ffi_try!({
                let ctx = unsafe { Box::from_raw(expr_ptr) };
                let by = unsafe { Box::from_raw(by_ptr) }; 
                
                let window_size_str = ptr_to_str(window_size_ptr).unwrap();
                
                // Parse Duration
                let duration = Duration::parse(window_size_str);
                
                // Update: Use u8 helper directly
                let closed_window = parse_closed_window(closed);

                // Build Options
                let options = RollingOptionsDynamicWindow {
                    window_size: duration,
                    min_samples: min_periods,
                    closed_window: closed_window,
                    fn_params: None,
                };

                // Call expr.rolling_xxx_by(by, options)
                let new_expr = ctx.inner.$method(
                    by.inner, 
                    options
                );
                
                Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
            })
        }
    };
}

/// EWM Ops Macro (Unified)
/// Signature: fn name(ptr, alpha, adjust, bias, min_periods, ignore_nulls)
macro_rules! gen_ewm_op {
    ($func_name:ident, $method:ident) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $func_name(
            expr_ptr: *mut ExprContext,
            alpha: f64,
            adjust: bool,
            bias: bool,        // Unified: mean also takes bias now
            min_periods: usize,
            ignore_nulls: bool
        ) -> *mut ExprContext {
            ffi_try!({
                let ctx = unsafe { Box::from_raw(expr_ptr) };
                
                let options = EWMOptions {
                    alpha: alpha,
                    adjust: adjust,
                    bias: bias,
                    min_samples: min_periods,
                    ignore_nulls: ignore_nulls,
                };

                let new_expr = ctx.inner.$method(options);
                Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
            })
        }
    };
}

#[macro_export]
macro_rules! impl_expr_namespace_expr_arg {
    ($ffi_name:ident, $namespace:ident, $method:ident) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $ffi_name(
            expr_ptr: *mut ExprContext, 
            arg_ptr: *mut ExprContext
        ) -> *mut ExprContext {
            ffi_try!({
                let ctx = unsafe { Box::from_raw(expr_ptr) };
                let arg = unsafe { Box::from_raw(arg_ptr) };
                
                let new_expr = ctx.inner.$namespace().$method(arg.inner);
                
                Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
            })
        }
    };
}

// ==========================================
// Boilerplate Killer
// ==========================================

// --- Group 1: lit funcs ---
gen_lit_ctor!(pl_expr_lit_i32, i32);
gen_lit_ctor!(pl_expr_lit_i64, i64);
gen_lit_ctor!(pl_expr_lit_bool, bool);
gen_lit_ctor!(pl_expr_lit_f16, pf16);
gen_lit_ctor!(pl_expr_lit_f32, f32);
gen_lit_ctor!(pl_expr_lit_f64, f64);
gen_lit_ctor!(pl_expr_lit_i8, i8);
gen_lit_ctor!(pl_expr_lit_u8, u8);
gen_lit_ctor!(pl_expr_lit_i16, i16);
gen_lit_ctor!(pl_expr_lit_u16, u16);
gen_lit_ctor!(pl_expr_lit_u32, u32);
gen_lit_ctor!(pl_expr_lit_u64, u64);

// --- Group 2: String col and lit ---
// gen_str_ctor!(pl_expr_col, col);
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_col(name: *const c_char) -> *mut ExprContext {
    ffi_try!({
        let name_str = if name.is_null() {
            ""
        } else {
            unsafe {
                CStr::from_ptr(name)
                    .to_str()
                    .map_err(|e| PolarsError::ComputeError(format!("Invalid UTF-8 in column name: {}", e).into()))?
            }
        };

        let expr = if name_str.is_empty() {
            polars::lazy::dsl::Expr::Element
        } else {
            col(name_str)
        };

        Ok(Box::into_raw(Box::new(ExprContext { inner: expr })))
    })
}
gen_str_ctor!(pl_expr_lit_str, lit);

// --- Group 3: Unarp Ops ---
gen_unary_op!(pl_expr_neg, neg);
/// Rechunking inside a query is gone from Polars 2.x (it has no defined effect there): the expression as it is.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rechunk(expr_ptr: *mut ExprContext) -> *mut ExprContext {
    expr_ptr
}
gen_unary_op!(pl_expr_approx_n_unique, approx_n_unique);
gen_unary_op!(pl_expr_sum, sum);
gen_unary_op!(pl_expr_mean, mean);
gen_unary_op!(pl_expr_max, max);
gen_unary_op!(pl_expr_nan_max, nan_max);
gen_unary_op!(pl_expr_nan_min, nan_min);
gen_unary_op!(pl_expr_min, min);
gen_unary_op!(pl_expr_abs, abs);
gen_unary_op!(pl_expr_null_count, null_count);
gen_unary_op!(pl_expr_n_unique,n_unique);
gen_unary_op!(pl_expr_product, product);
gen_unary_op!(pl_expr_rle, rle);
gen_unary_op!(pl_expr_rle_id, rle_id);
gen_unary_op!(pl_expr_peak_max, peak_max);
gen_unary_op!(pl_expr_peak_min,peak_min);
gen_unary_op!(pl_expr_to_physical,to_physical);

gen_unary_op!(pl_expr_bitwise_and, bitwise_and);
gen_unary_op!(pl_expr_bitwise_or, bitwise_or);
gen_unary_op!(pl_expr_bitwise_xor, bitwise_xor);
gen_unary_op!(pl_expr_bitwise_count_ones, bitwise_count_ones);
gen_unary_op!(pl_expr_bitwise_count_zeros, bitwise_count_zeros);
gen_unary_op!(pl_expr_bitwise_leading_ones, bitwise_leading_ones);
gen_unary_op!(pl_expr_bitwise_leading_zeros, bitwise_leading_zeros);
gen_unary_op!(pl_expr_bitwise_trailing_ones, bitwise_trailing_ones);
gen_unary_op!(pl_expr_bitwise_trailing_zeros, bitwise_trailing_zeros);

gen_unary_op!(pl_expr_first, first);
gen_unary_op!(pl_expr_first_non_null, first_non_null);
gen_unary_op!(pl_expr_last_non_null, last_non_null);
gen_unary_op!(pl_expr_last, last);
gen_unary_op!(pl_expr_reverse, reverse);
gen_unary_op!(pl_expr_upper_bound, upper_bound);
gen_unary_op!(pl_expr_lower_bound, lower_bound);
gen_unary_op_arg_bool!(pl_expr_any, any);
gen_unary_op_arg_bool!(pl_expr_all, all);
gen_unary_op_arg_bool!(pl_expr_is_empty, is_empty);
gen_unary_op_arg_bool!(pl_expr_item, item);
// Logic Not (!)
gen_unary_op!(pl_expr_not, not);
// is_null()
gen_unary_op!(pl_expr_is_null, is_null);
gen_unary_op!(pl_expr_is_not_null, is_not_null);
gen_unary_op!(pl_expr_has_nulls, has_nulls);
gen_unary_op!(pl_expr_is_nan, is_nan);
gen_unary_op!(pl_expr_is_not_nan, is_not_nan);
gen_unary_op!(pl_expr_is_infinite, is_infinite);
gen_unary_op!(pl_expr_is_finite, is_finite);
gen_unary_op!(pl_expr_is_first_distinct, is_first_distinct);
gen_unary_op!(pl_expr_is_last_distinct, is_last_distinct);
gen_unary_op!(pl_expr_drop_nulls, drop_nulls);
gen_unary_op!(pl_expr_drop_nans, drop_nans);
// dupilicated and unique
gen_unary_op!(pl_expr_unique, unique);
gen_unary_op!(pl_expr_unique_counts, unique_counts);
gen_unary_op!(pl_expr_unique_stable, unique_stable);
gen_unary_op!(pl_expr_is_duplicated, is_duplicated);
gen_unary_op!(pl_expr_is_unique, is_unique);
// Math Ops
gen_unary_op!(pl_expr_sqrt,sqrt);
gen_unary_op!(pl_expr_cbrt, cbrt);
gen_unary_op!(pl_expr_exp,exp);
// Arg Ops
gen_unary_op!(pl_expr_arg_unique,arg_unique);
gen_unary_op!(pl_expr_arg_min,arg_min);
gen_unary_op!(pl_expr_arg_max,arg_max);
// --- Trigonometry ---
gen_unary_op!(pl_expr_sin, sin);
gen_unary_op!(pl_expr_cos, cos);
gen_unary_op!(pl_expr_tan, tan);
gen_unary_op!(pl_expr_cot, cot);

gen_unary_op!(pl_expr_arcsin, arcsin);
gen_unary_op!(pl_expr_arccos, arccos);
gen_unary_op!(pl_expr_arctan, arctan);
gen_binary_op!(pl_expr_arctan2, arctan2);
 
gen_unary_op!(pl_expr_sinh, sinh);
gen_unary_op!(pl_expr_cosh, cosh);
gen_unary_op!(pl_expr_tanh, tanh);

gen_unary_op!(pl_expr_arcsinh, arcsinh);
gen_unary_op!(pl_expr_arccosh, arccosh);
gen_unary_op!(pl_expr_arctanh, arctanh);

gen_unary_op!(pl_expr_degrees, degrees);
gen_unary_op!(pl_expr_radians, radians);

gen_unary_op!(pl_expr_sign, sign); // Sign func (-1, 0, 1)
gen_unary_op!(pl_expr_ceil, ceil); // ceiling round
gen_unary_op!(pl_expr_floor, floor); // flooring round

// --- Group 4: Binary Ops ---
gen_binary_op!(pl_expr_eq, eq); // ==
gen_binary_op!(pl_expr_eq_missing, eq_missing); // ==
gen_binary_op!(pl_expr_neq, neq); // !=
gen_binary_op!(pl_expr_neq_missing, neq_missing); // !=
gen_binary_op!(pl_expr_gt, gt); // >
gen_binary_op!(pl_expr_gt_eq, gt_eq); // >=
gen_binary_op!(pl_expr_lt, lt);       // <
gen_binary_op!(pl_expr_lt_eq, lt_eq); // <=
gen_binary_op!(pl_expr_filter,filter);

gen_binary_op!(pl_expr_max_by, max_by); 
gen_binary_op!(pl_expr_min_by, min_by); 

gen_binary_op!(pl_expr_clip_max, clip_max); 
gen_binary_op!(pl_expr_clip_min, clip_min); 

gen_binary_op!(pl_expr_repeat_by, repeat_by); 

// Arithmetic
gen_binary_op!(pl_expr_add, add); // +
gen_binary_op!(pl_expr_sub, sub); // -
gen_binary_op!(pl_expr_mul, mul); // *
gen_binary_op!(pl_expr_div, div); // /
gen_binary_op!(pl_expr_floor_div, floor_div); // //
gen_binary_op!(pl_expr_rem, rem); // % 
// Logic Ops
gen_binary_op!(pl_expr_and, and); // &
gen_binary_op!(pl_expr_or, or);   // |
gen_binary_op!(pl_expr_xor, xor); // xor
// Null Ops
gen_binary_op!(pl_expr_fill_null, fill_null);
gen_binary_op!(pl_expr_fill_nan, fill_nan);
gen_binary_op!(pl_expr_interpolate_by, interpolate_by);
// Math Ops
gen_binary_op!(pl_expr_pow,pow);
gen_unary_op!(pl_expr_log1p, log1p);
gen_binary_op!(pl_expr_log,log);
gen_binary_op!(pl_expr_dot,dot);

// --- Cumulative Functions ---
gen_unary_op_arg_bool!(pl_expr_cum_sum, cum_sum);
gen_unary_op_arg_bool!(pl_expr_cum_max, cum_max);
gen_unary_op_arg_bool!(pl_expr_cum_min, cum_min);
gen_unary_op_arg_bool!(pl_expr_cum_prod, cum_prod);
gen_unary_op_arg_bool!(pl_expr_cum_count, cum_count);
gen_unary_op_arg_bool!(pl_expr_mode, mode);
// --- EWM Functions ---
// Mean/Std/Var all share the same signature now
gen_ewm_op!(pl_expr_ewm_mean, ewm_mean);
gen_ewm_op!(pl_expr_ewm_std, ewm_std);
gen_ewm_op!(pl_expr_ewm_var, ewm_var);
gen_ewm_op!(pl_expr_ewm_sum, ewm_sum);

// --- Group 5: Namespace Ops ---

gen_rolling_op!(pl_expr_rolling_mean, rolling_mean);
gen_rolling_op!(pl_expr_rolling_sum, rolling_sum);
gen_rolling_op!(pl_expr_rolling_min, rolling_min);
gen_rolling_op!(pl_expr_rolling_max, rolling_max);
gen_rolling_op!(pl_expr_rolling_std, rolling_std);
gen_rolling_op!(pl_expr_rolling_median, rolling_median);

gen_rolling_by_op!(pl_expr_rolling_mean_by, rolling_mean_by);
gen_rolling_by_op!(pl_expr_rolling_sum_by, rolling_sum_by);
gen_rolling_by_op!(pl_expr_rolling_min_by, rolling_min_by);
gen_rolling_by_op!(pl_expr_rolling_max_by, rolling_max_by);
gen_rolling_by_op!(pl_expr_rolling_std_by, rolling_std_by);
gen_rolling_by_op!(pl_expr_rolling_median_by, rolling_median_by);

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_alias(expr_ptr: *mut ExprContext, name_ptr: *const c_char) -> *mut ExprContext {
    ffi_try!({
        let expr_ctx = unsafe { Box::from_raw(expr_ptr) };
        let name = ptr_to_str(name_ptr).unwrap();
        let new_expr = expr_ctx.inner.alias(name);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_lit_null() -> *mut Expr {
    ffi_try!({
    let e = lit(Null {});
    Ok(Box::into_raw(Box::new(e)))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_head(
    expr_ptr: *mut ExprContext, 
    length: usize
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let new_expr = ctx.inner.head(Some(length));
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_tail(
    expr_ptr: *mut ExprContext, 
    length: usize
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let new_expr = ctx.inner.tail(Some(length));
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_slice(
    expr_ptr: *mut ExprContext, 
    offset_ptr: *mut ExprContext,
    length_ptr: *mut ExprContext
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let offset = unsafe { Box::from_raw(offset_ptr) };
        let length = unsafe { Box::from_raw(length_ptr) };
        let new_expr = ctx.inner.slice(offset.inner,length.inner);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_reshape(
    expr_ptr: *mut ExprContext,
    dims_ptr: *const i64,
    dims_len: usize,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let dims = unsafe { from_raw_parts(dims_ptr, dims_len) };
        
        let new_expr = ctx.inner.reshape(dims);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_is_in(
    expr_ptr: *mut ExprContext, 
    other_ptr: *mut ExprContext,
    nulls_equal : bool
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let other = unsafe { Box::from_raw(other_ptr) };

        let new_expr = ctx.inner.is_in(other.inner,nulls_equal);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}


#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_is_close(
    expr_ptr: *mut ExprContext, 
    other_ptr: *mut ExprContext,
    abs_tol: f64,
    rel_tol : f64,
    nans_equal: bool
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let other = unsafe { Box::from_raw(other_ptr) };

        let new_expr = ctx.inner.is_close(other.inner,abs_tol,rel_tol,nans_equal);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ==========================================
// Gather(Take)
// ==========================================

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_get(
    expr_ptr: *mut ExprContext,
    idx_ptr: *mut ExprContext,
    null_on_oob: bool,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let idx = unsafe { Box::from_raw(idx_ptr) };
        
        let new_expr = ctx.inner.get(idx.inner, null_on_oob);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_gather(
    expr_ptr: *mut ExprContext,
    idx_ptr: *mut ExprContext,
    null_on_oob: bool,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let idx = unsafe { Box::from_raw(idx_ptr) };
        
        let new_expr = ctx.inner.gather(idx.inner, null_on_oob);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_gather_every(
    expr_ptr: *mut ExprContext,
    n: usize,
    offset: usize,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let new_expr = ctx.inner.gather_every(n, offset);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ==========================================
// Sort
// ==========================================

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_sort(
    expr_ptr: *mut ExprContext,
    descending: bool,
    nulls_last: bool,
    multithreaded: bool,
    maintain_order: bool,
    limit_ptr: *const IdxSize, 
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let limit = if limit_ptr.is_null() {
            None
        } else {
            Some(unsafe { *limit_ptr })
        };

        let options = SortOptions {
            descending,
            nulls_last,
            multithreaded,
            maintain_order,
            limit,
        };
        
        let new_expr = ctx.inner.sort(options);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_sort_by(
    expr_ptr: *mut ExprContext,
    by_ptr: *const *mut ExprContext,
    by_len: usize,
    
    descending_ptr: *const bool,
    descending_len: usize,
    
    nulls_last_ptr: *const bool,
    nulls_last_len: usize,
    
    multithreaded: bool,
    maintain_order: bool,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let by_exprs = if by_ptr.is_null() || by_len == 0 {
            vec![]
        } else {
            unsafe { consume_exprs_array(by_ptr, by_len) }
        };
        
        let descending = if descending_ptr.is_null() || descending_len == 0 {
            vec![false] 
        } else {
            unsafe { std::slice::from_raw_parts(descending_ptr, descending_len).to_vec() }
        };

        let nulls_last = if nulls_last_ptr.is_null() || nulls_last_len == 0 {
            vec![false] 
        } else {
            unsafe { std::slice::from_raw_parts(nulls_last_ptr, nulls_last_len).to_vec() }
        };

        let options = SortMultipleOptions {
            descending,
            nulls_last,
            multithreaded,
            maintain_order,
            limit: None, 
        };
        
        let new_expr = ctx.inner.sort_by(&by_exprs, options);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ==========================================
// Arg Ops
// ==========================================
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_arg_sort(
    expr_ptr: *mut ExprContext,
    descending: bool,
    nulls_last: bool,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let new_expr = ctx.inner.arg_sort(descending, nulls_last);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_arg_sort_by(
    by_exprs: *const *mut ExprContext,
    num_exprs: usize,
    descending: *const bool,
    nulls_last: *const bool,
    multithreaded: bool,
    maintain_order: bool,
) -> *mut ExprContext {
    ffi_try!({
        let by_vec = unsafe { consume_exprs_array(by_exprs, num_exprs) };

        let desc_vec = if descending.is_null() {
            vec![false; num_exprs]
        } else {
            unsafe { std::slice::from_raw_parts(descending, num_exprs) }.to_vec()
        };

        let nulls_vec = if nulls_last.is_null() {
            vec![false; num_exprs]
        } else {
            unsafe { std::slice::from_raw_parts(nulls_last, num_exprs) }.to_vec()
        };

        let sort_options = SortMultipleOptions {
            descending: desc_vec,
            nulls_last: nulls_vec,
            multithreaded,
            maintain_order,
            limit:None
        };

        let new_expr = arg_sort_by(by_vec, sort_options);

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn pl_expr_arg_where(
    condition_ptr: *mut ExprContext,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(condition_ptr) };
        
        let expr = arg_where(ctx.inner);

        Ok(Box::into_raw(Box::new(ExprContext { inner:expr })))
    })
}

// ==========================================
// Index Of
// ==========================================
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_index_of(
    expr_ptr: *mut ExprContext,
    element_ptr: *mut ExprContext
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let element = unsafe { Box::from_raw(element_ptr) };
        
        let new_expr = ctx.inner.index_of(element.inner);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ==========================================
// SearchSorted
// ==========================================
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_search_sorted(
    expr_ptr: *mut ExprContext,
    element_ptr: *mut ExprContext,
    side: u8, 
    descending: bool,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let element = unsafe { Box::from_raw(element_ptr) };
        
        let search_side = match side {
            1 => SearchSortedSide::Left,
            2 => SearchSortedSide::Right,
            _ => SearchSortedSide::Any, 
        };

        let new_expr = ctx.inner.search_sorted(element.inner, search_side, descending);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ==========================================
// EWM By (Time-based EWM)
// ==========================================

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_ewm_mean_by(
    expr_ptr: *mut ExprContext,
    by_ptr: *mut ExprContext,       // The 'times' expression
    half_life_ptr: *const c_char    // Duration string, e.g. "1d", "12h"
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let by = unsafe { Box::from_raw(by_ptr) };
        
        let half_life_str = ptr_to_str(half_life_ptr).unwrap();
        
        let half_life = Duration::parse(half_life_str);

        let new_expr = ctx.inner.ewm_mean_by(by.inner, half_life);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_ewm_sum_by(
    expr_ptr: *mut ExprContext,
    by_ptr: *mut ExprContext,       // The 'times' expression
    half_life_ptr: *const c_char    // Duration string, e.g. "1d", "12h"
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let by = unsafe { Box::from_raw(by_ptr) };
        
        let half_life_str = ptr_to_str(half_life_ptr).unwrap();
        
        let half_life = Duration::parse(half_life_str);

        let new_expr = ctx.inner.ewm_sum_by(by.inner, half_life);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
// ==========================================
// Bitwise Operations (Shift)
// ==========================================

// Macro for shift op
macro_rules! impl_shift_op {
    ($s:ident, $n:ident, $op:tt) => {{
        match $s.dtype() {
            // Signed Integers
            DataType::Int8 => {
                let ca = $s.i8()?;
                Ok(ca.apply_values(|v| v $op $n).into_series())
            },
            DataType::Int16 => Ok($s.i16()?.apply_values(|v| v $op $n).into_series()),
            DataType::Int32 => Ok($s.i32()?.apply_values(|v| v $op $n).into_series()),
            DataType::Int64 => Ok($s.i64()?.apply_values(|v| v $op $n).into_series()),
            
            // Unsigned Integers
            DataType::UInt8 => Ok($s.u8()?.apply_values(|v| v $op $n).into_series()),
            DataType::UInt16 => Ok($s.u16()?.apply_values(|v| v $op $n).into_series()),
            DataType::UInt32 => Ok($s.u32()?.apply_values(|v| v $op $n).into_series()),
            DataType::UInt64 => Ok($s.u64()?.apply_values(|v| v $op $n).into_series()),
            
            // Other dtype not supported
            dt => polars_bail!(ComputeError: "Bitwise shift not supported for dtype: {}", dt),
        }
    }}
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_bit_shl(expr_ptr: *mut ExprContext, n: i32) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let function = move |c: Column| {
            let s = c.as_materialized_series();
            
            let op_result: PolarsResult<Series> = impl_shift_op!(s, n, <<);
            let res_series = op_result?;
            
            Ok(Column::from(res_series))
        };

        let output_map = |_input_schema: &Schema, input_field: &Field| crate::utils::known_field(input_field);

        let new_expr = ctx.inner.map(function, output_map);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_bit_shr(expr_ptr: *mut ExprContext, n: i32) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let function = move |c: Column| {
            let s = c.as_materialized_series();
            let op_result: PolarsResult<Series> = impl_shift_op!(s, n, >>);
            let res_series = op_result?;

            Ok(Column::from(res_series))
        };

        let output_map = |_input_schema: &Schema, input_field: &Field| crate::utils::known_field(input_field);

        let new_expr = ctx.inner.map(function, output_map);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ==========================================
// String Operations 
// ==========================================

#[unsafe(no_mangle)]
pub extern "C" fn pl_format_str(
    format_ptr: *const c_char,
    exprs_ptr: *const *mut ExprContext,
    exprs_len: usize
) -> *mut ExprContext {
    ffi_try!({
        let format_template = if format_ptr.is_null() {
            ""
        } else {
            unsafe { std::ffi::CStr::from_ptr(format_ptr) }
                .to_str()
                .map_err(|e| PolarsError::ComputeError(format!("Invalid UTF-8 in format string: {}", e).into()))?
        };

        let mut exprs = Vec::with_capacity(exprs_len);
        let ptr_slice = unsafe { std::slice::from_raw_parts(exprs_ptr, exprs_len) };
        for &ptr in ptr_slice {
            let expr_ctx = unsafe { Box::from_raw(ptr) };
            exprs.push(expr_ctx.inner);
        }

        let new_expr = format_str(format_template, &exprs)?;
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ==========================================
// clone expr
// ==========================================
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_clone(ptr: *mut ExprContext) -> *mut ExprContext {
    let ctx = unsafe { &*ptr };
    let new_expr = ctx.inner.clone();
    Box::into_raw(Box::new(ExprContext { inner: new_expr }))
}

// ==========================================
// Intervals
// ==========================================
// --- IsBetween ---
// expr.is_between(lower, upper)
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_is_between(
    expr_ptr: *mut ExprContext,
    lower_ptr: *mut ExprContext,
    upper_ptr: *mut ExprContext,
    closed: u8
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let lower = unsafe { Box::from_raw(lower_ptr) };
        let upper = unsafe { Box::from_raw(upper_ptr) };

        let closed_interval = parse_closed_interval(closed);

        let new_expr = ctx.inner.is_between(lower.inner, upper.inner, closed_interval);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// --- DateTime Literal ---
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_lit_datetime(
    micros: i64
) -> *mut ExprContext {
    ffi_try!({
        let lit_expr = lit(micros);
        let dt_expr = lit_expr.cast(DataType::Datetime(TimeUnit::Microseconds, None));
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: dt_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_lit_date(
    days: i32
) -> *mut ExprContext {
    ffi_try!({
        let lit_expr = lit(days);
        let dt_expr = lit_expr.cast(DataType::Date);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: dt_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_lit_time(
    nanoseconds: i64
) -> *mut ExprContext {
    ffi_try!({
        let lit_expr = lit(nanoseconds);
        let dt_expr = lit_expr.cast(DataType::Time);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: dt_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_lit_duration(
    microseconds: i64
) -> *mut ExprContext {
    ffi_try!({
        let lit_expr = lit(microseconds);
        
        let dur_expr = lit_expr.cast(DataType::Duration(TimeUnit::Microseconds));
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: dur_expr })))
    })
}

// lit Decimal and Int128
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_lit_decimal(
    low: u64,  // C# split low part
    high: i64, // C# split high part
    scale: u32,
) -> *mut ExprContext {
    ffi_try!({
        // Rebuild i128 (Unscaled Value)
        let v = ((high as i128) << 64) | (low as i128);

        let scalar = Scalar::new(
            DataType::Decimal(38, scale as usize),
            AnyValue::Decimal(v, 38, scale as usize),
        );

        let expr = lit(scalar);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_lit_i128(
    low: u64,  // C# split low part
    high: i64 // C# split high part
) -> *mut ExprContext {
    ffi_try!({
        let v = ((high as i128) << 64) | (low as i128);
        let expr = lit(v); 
        Ok(Box::into_raw(Box::new(ExprContext { inner: expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_lit_series(
    series_ptr: *mut SeriesContext
) -> *mut ExprContext {
    ffi_try!({
        let s_ctx = unsafe { Box::from_raw(series_ptr) };
        let s = s_ctx.series;

        let expr = lit(s);

        Ok(Box::into_raw(Box::new(ExprContext { inner: expr })))
    })
}

// ==========================================
// Concat Ops 
// ==========================================

#[unsafe(no_mangle)]
pub extern "C" fn pl_concat_str(
    exprs_ptr: *const *mut ExprContext,
    exprs_len: usize,
    separator_ptr: *const c_char,
    ignore_nulls: bool
) -> *mut ExprContext {
    ffi_try!({
        let separator = if separator_ptr.is_null() {
            ""
        } else {
            unsafe { CStr::from_ptr(separator_ptr) }
                .to_str()
                .map_err(|e| PolarsError::ComputeError(format!("Invalid UTF-8 in separator: {}", e).into()))?
        };

        let mut exprs = Vec::with_capacity(exprs_len);
        let ptr_slice = unsafe { std::slice::from_raw_parts(exprs_ptr, exprs_len) };
        for &ptr in ptr_slice {
            let expr_ctx = unsafe { Box::from_raw(ptr) };
            exprs.push(expr_ctx.inner);
        }

        let new_expr = concat_str(exprs, separator, ignore_nulls);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_concat_expr(
    exprs_ptr: *const *mut ExprContext,
    exprs_len: usize,
    rechunk: bool
) -> *mut ExprContext {
    ffi_try!({
        let mut exprs = Vec::with_capacity(exprs_len);
        let ptr_slice = unsafe { std::slice::from_raw_parts(exprs_ptr, exprs_len) };
        for &ptr in ptr_slice {
            let expr_ctx = unsafe { Box::from_raw(ptr) };
            exprs.push(expr_ctx.inner);
        }

        let new_expr = concat_expr(exprs, rechunk)?;
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ==========================================
// Math
// ==========================================

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_round(
    expr_ptr: *mut ExprContext, 
    decimals: u32,
    mode_code:u8
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        // default round
        let mode = match mode_code {
            0 => RoundMode::HalfAwayFromZero,
            1 => RoundMode::HalfToEven,
            2 => RoundMode::ToZero,
            _ => RoundMode::HalfToEven
        };
        let new_expr = ctx.inner.round(decimals, mode); 
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_round_sig_figs(
    expr_ptr: *mut ExprContext, 
    digits: i32
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };

        let new_expr = ctx.inner.round_sig_figs(digits); 
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_reinterpret(
    expr_ptr: *mut ExprContext,
    signed:bool,
    dtype_ptr: *mut DataTypeContext,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let (opt_signed, opt_dtype) = if dtype_ptr.is_null() {
            (Some(signed), None)
        } else {
            let dtype = unsafe { &*dtype_ptr };
            (None, Some(dtype.dtype.clone()))
        };

        // 3. 调用 0.54 的官方 API
        let new_expr = ctx.inner.reinterpret(opt_signed, opt_dtype);
        
        // 4. 重新装箱返回
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_truncate(
    expr_ptr: *mut ExprContext, 
    digits: u32
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };

        let new_expr = ctx.inner.truncate(digits); 
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_shuffle(
    expr_ptr: *mut ExprContext,
    has_seed: bool,
    seed: u64,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let seed_opt = if has_seed { Some(seed) } else { None };
        
        let new_expr = ctx.inner.shuffle(seed_opt);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_sample_n(
    expr_ptr: *mut ExprContext,
    n_ptr: *mut ExprContext,
    with_replacement: bool,
    shuffle: *const bool,
    has_seed: bool,
    seed: u64,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let n_ctx = unsafe { Box::from_raw(n_ptr) };
        let seed_opt = if has_seed { Some(seed) } else { None };
        let shfl = if shuffle.is_null() { None } else { Some(unsafe { *shuffle }) };
        
        let new_expr = ctx.inner.sample_n(
            n_ctx.inner,
            with_replacement,
            shfl,
            seed_opt,
        );
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_sample_frac(
    expr_ptr: *mut ExprContext,
    frac_ptr: *mut ExprContext,
    with_replacement: bool,
    shuffle: *const bool,
    has_seed: bool,
    seed: u64,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let frac_ctx = unsafe { Box::from_raw(frac_ptr) };
        let seed_opt = if has_seed { Some(seed) } else { None };
        let shfl = if shuffle.is_null() { None } else { Some(unsafe { *shuffle }) };
        
        let new_expr = ctx.inner.sample_frac(
            frac_ctx.inner,
            with_replacement,
            shfl,
            seed_opt,
        );
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_is_sorted(
    expr_ptr: *mut ExprContext,
    descending: *const bool,
    nulls_last: *const bool
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let desc = if descending.is_null() { None } else { Some(unsafe { *descending }) };
        let nuls = if nulls_last.is_null() { None } else { Some(unsafe { *nulls_last }) };
        
        let new_expr = ctx.inner.is_sorted(
            desc,
            nuls,
        );
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ==========================================
// Meta Data
// ==========================================
#[unsafe(no_mangle)]
pub extern "C" fn pl_len() -> *mut ExprContext {
    ffi_try!({
        // polars::prelude::len()
        let expr = len(); 
        Ok(Box::into_raw(Box::new(ExprContext { inner: expr })))
    })
}


// --- Rolling Var ---
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rolling_var(
    expr_ptr: *mut ExprContext,
    window_size_ptr: *const c_char,
    min_periods: usize,
    weights_ptr: *const f64, 
    weights_len: usize,      
    center: bool,  
    ddof: u8
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let window_size_str = ptr_to_str(window_size_ptr).unwrap();
        let window_size = parse_fixed_window_size(window_size_str)?;

        let params = RollingFnParams::Var(RollingVarParams { ddof });

        let weights = if !weights_ptr.is_null() && weights_len > 0 {
                    let slice = unsafe { std::slice::from_raw_parts(weights_ptr, weights_len) };
                    Some(slice.to_vec())
                } else {
                    None
                };

        let options = RollingOptionsFixedWindow {
            window_size,
            min_samples: min_periods,
            weights: weights,
            center: center,
            fn_params: Some(params),
        };

        let new_expr = ctx.inner.rolling_var(options);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rolling_var_by(
    expr_ptr: *mut ExprContext,
    window_size_ptr: *const c_char,
    min_periods: usize,
    by_ptr: *mut ExprContext,
    closed: u8,
    ddof: u8 
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let by = unsafe { Box::from_raw(by_ptr) };
        
        let window_size_str = ptr_to_str(window_size_ptr).unwrap();
        let duration = Duration::parse(window_size_str);
        let closed_window = parse_closed_window(closed);

        let params = RollingFnParams::Var(RollingVarParams { ddof });

        let options = RollingOptionsDynamicWindow {
            window_size: duration,
            min_samples: min_periods,
            closed_window,
            fn_params: Some(params),
        };

        let new_expr = ctx.inner.rolling_var_by(by.inner, options);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// --- Skews ---
gen_unary_op_arg_bool!(pl_expr_skew, skew);

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rolling_skew(
    expr_ptr: *mut ExprContext,
    window_size_ptr: *const c_char,
    min_periods: usize,
    weights_ptr: *const f64, 
    weights_len: usize,      
    center: bool,  
    bias: bool 
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let window_size_str = ptr_to_str(window_size_ptr).unwrap();
        let window_size = parse_fixed_window_size(window_size_str)?;
        let weights = if !weights_ptr.is_null() && weights_len > 0 {
                    let slice = unsafe { std::slice::from_raw_parts(weights_ptr, weights_len) };
                    Some(slice.to_vec())
                } else {
                    None
                };
        let params = RollingFnParams::Skew { bias };

        let options = RollingOptionsFixedWindow {
            window_size,
            min_samples: min_periods,
            weights: weights,
            center: center,
            fn_params: Some(params),
        };

        let new_expr = ctx.inner.rolling_skew(options);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
// --- Kurtosis
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_kurtosis(
    expr_ptr: *mut ExprContext,
    fisher: bool,
    bias: bool
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let new_expr = ctx.inner.kurtosis(fisher, bias);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rolling_kurtosis(
    expr_ptr: *mut ExprContext,
    window_size_ptr: *const c_char,
    min_periods: usize,
    weights_ptr: *const f64, 
    weights_len: usize,      
    center: bool,  
    fisher: bool, 
    bias: bool    
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let window_size_str = ptr_to_str(window_size_ptr).unwrap();
        let window_size = parse_fixed_window_size(window_size_str)?;

        let weights = if !weights_ptr.is_null() && weights_len > 0 {
                    let slice = unsafe { std::slice::from_raw_parts(weights_ptr, weights_len) };
                    Some(slice.to_vec())
                } else {
                    None
                };

        let params = RollingFnParams::Kurtosis { fisher, bias };

        let options = RollingOptionsFixedWindow {
            window_size,
            min_samples: min_periods,
            weights: weights,
            center: center,
            fn_params: Some(params),
        };

        let new_expr = ctx.inner.rolling_kurtosis(options);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// --- Ranks ---

// Helper: Map u8 to RankMethod
// C# Enum mapping:
// 0 = Average (Default), 1 = Min, 2 = Max, 3 = Dense, 4 = Ordinal, 5 = Random
fn parse_rank_method(val: u8) -> RankMethod {
    match val {
        1 => RankMethod::Min,
        2 => RankMethod::Max,
        3 => RankMethod::Dense,
        4 => RankMethod::Ordinal,
        5 => RankMethod::Random,
        _ => RankMethod::Average,
    }
}
fn parse_rolling_rank_method(val: u8) -> RollingRankMethod {
    match val {
        1 => RollingRankMethod::Min,
        2 => RollingRankMethod::Max,
        3 => RollingRankMethod::Dense,
        4 => RollingRankMethod::Random,
        _ => RollingRankMethod::Average,
    }
}
// rank(method, descending, seed)
// method: "average", "min", "max", "dense", "ordinal", "random"
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rank(
    expr_ptr: *mut ExprContext,
    method: u8, // Changed from *const c_char, removed _ptr suffix
    descending: bool,
    seed_ptr: *const u64
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let rank_method = parse_rank_method(method);

        let options = RankOptions {
            method: rank_method,
            descending,
        };

        let seed = if seed_ptr.is_null() {
            None
        } else {
            Some(unsafe { *seed_ptr })
        };

        let new_expr = ctx.inner.rank(options, seed);

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rolling_rank(
    expr_ptr: *mut ExprContext,
    window_size_ptr: *const c_char,
    min_periods: usize,
    method: u8,                            
    seed_ptr: *const u64,  
    weights_ptr: *const f64,
    weights_len: usize,
    center: bool
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let window_size_str = ptr_to_str(window_size_ptr).unwrap();
        let window_size = parse_fixed_window_size(window_size_str)?;
        
        let rank_method = parse_rolling_rank_method(method); 
        let seed = if seed_ptr.is_null() { None } else { Some(unsafe { *seed_ptr }) };

        let rank_params = RollingFnParams::Rank {
            method: rank_method,
            seed: seed
        };

        let weights = if !weights_ptr.is_null() && weights_len > 0 {
            let slice = unsafe { std::slice::from_raw_parts(weights_ptr, weights_len) };
            Some(slice.to_vec())
        } else {
            None
        };

        let options = RollingOptionsFixedWindow {
            window_size,
            min_samples: min_periods,
            weights,
            center: center,
            fn_params: Some(rank_params) 
        };

        let new_expr = ctx.inner.rolling_rank(options);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rolling_rank_by(
    expr_ptr: *mut ExprContext,
    method: u8,                     
    seed_ptr: *const u64,           
    window_size_ptr: *const c_char,
    min_periods: usize,
    by_ptr: *mut ExprContext,       
    closed: u8
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let by = unsafe { Box::from_raw(by_ptr) }; 
        
        let window_size_str = ptr_to_str(window_size_ptr).unwrap();
        let duration = Duration::parse(window_size_str);
        let closed_window = parse_closed_window(closed);

        let rank_method = parse_rolling_rank_method(method);

        let seed = if seed_ptr.is_null() {
            None
        } else {
            Some(unsafe { *seed_ptr })
        };

        let rank_params = RollingFnParams::Rank {
            method: rank_method,
            seed: seed
        };

        let options = RollingOptionsDynamicWindow {
            window_size: duration,
            min_samples: min_periods,
            closed_window,
            fn_params: Some(rank_params) 
        };

        let new_expr = ctx.inner.rolling_rank_by(by.inner, options);

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
// --- Differences ---
// pct_change(n) -> (val - lag(n)) / lag(n)
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_pct_change(
    expr_ptr: *mut ExprContext,
    n: i64
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let new_expr = ctx.inner.pct_change(lit(n));
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_over(
    expr_ptr: *mut ExprContext,
    partition_by_ptr: *const *mut ExprContext,
    len: usize
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let partition_by = unsafe { consume_exprs_array(partition_by_ptr, len) };

        let new_expr = ctx.inner.over(partition_by)?;
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_over_with_options(
    expr_ptr: *mut ExprContext,
    partition_by_ptr: *const *mut ExprContext,
    partition_by_len: usize,
    order_by_ptr: *const *mut ExprContext,
    order_by_len: usize,
    descending: bool,
    nulls_last: bool,
    multithreaded: bool,
    maintain_order: bool,
    mapping_code: u8,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let partition_by = if partition_by_ptr.is_null() || partition_by_len == 0 {
            None
        } else {
            Some(unsafe { consume_exprs_array(partition_by_ptr, partition_by_len) })
        };

        let order_by = if order_by_ptr.is_null() || order_by_len == 0 {
            None
        } else {
            let exprs = unsafe { consume_exprs_array(order_by_ptr, order_by_len) };
            let sort_options = SortOptions {
                descending,
                nulls_last,
                multithreaded,
                maintain_order,
                limit: None, 
            };
            Some((exprs, sort_options))
        };

        let mapping = match mapping_code {
            0 => WindowMapping::GroupsToRows,
            1 => WindowMapping::Explode,
            2 => WindowMapping::Join,
            _ => WindowMapping::GroupsToRows, 
        };

        let new_expr = ctx.inner.over_with_options(
            partition_by,
            order_by,
            mapping
        )?;
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rolling(
    expr_ptr: *mut ExprContext,
    index_column_ptr: *mut ExprContext,
    period_ptr: *const c_char,
    offset_ptr: *const c_char,
    closed_window_code: u8,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let index_ctx = unsafe { Box::from_raw(index_column_ptr) };
        
        let period_str = unsafe { CStr::from_ptr(period_ptr) }
            .to_str()
            .map_err(|e| PolarsError::ComputeError(format!("Invalid UTF-8 for period: {}", e).into()))?;
        let period = Duration::try_parse(period_str)?;

        let offset_str = unsafe { CStr::from_ptr(offset_ptr) }
            .to_str()
            .map_err(|e| PolarsError::ComputeError(format!("Invalid UTF-8 for offset: {}", e).into()))?;
        let offset = Duration::try_parse(offset_str)?;

        let closed_window = parse_closed_window(closed_window_code);

        let new_expr = ctx.inner.rolling(
            index_ctx.inner,
            period,
            offset,
            closed_window
        );

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_cast(
    expr_ptr: *mut ExprContext, 
    dexpr_ptr: *mut DataTypeExprContext, 
    strict: bool,
    wrap_numerical: bool
) -> *mut ExprContext {
    ffi_try!({
        let expr_ctx = unsafe { Box::from_raw(expr_ptr) };
        let dexpr_ctx = unsafe { Box::from_raw(dexpr_ptr) };

        let options = match (strict, wrap_numerical) {
            (true, _) => CastOptions::Strict,
            (false, true) => CastOptions::Overflowing,
            (false, false) => CastOptions::NonStrict,
        };

        let new_expr = expr_ctx.inner.cast_with_options(dexpr_ctx.inner, options);

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// --- Time Series: Shift / Diff ---
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_shift(
    expr_ptr: *mut ExprContext,
    n_ptr: *mut ExprContext
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let n = unsafe { Box::from_raw(n_ptr) };
        // shift(n)
        let new_expr = ctx.inner.shift(n.inner); 
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
// diff(n, null_behavior)
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_diff(
    expr_ptr: *mut ExprContext,
    n_ptr: *mut ExprContext,
    null_behavior_code:u8
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let n = unsafe { Box::from_raw(n_ptr) };
        let behavior = match null_behavior_code {
            0 => NullBehavior::Ignore,
            1 => NullBehavior::Drop,
            _ => NullBehavior::Ignore
        };
        let new_expr = ctx.inner.diff(n.inner,behavior);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
// --- Time Series: Fill ---

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_fill_null_with_strategy(
    expr_ptr: *mut ExprContext,
    strategy_code: u8,
    limit: u32 // 0 = None (Unlimited)
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let limit_opt = if limit == 0 { None } else { Some(limit as u32) };
        
        let strategy = match strategy_code {
            0 => FillNullStrategy::Forward(limit_opt),
            1 => FillNullStrategy::Backward(limit_opt),
            2 => FillNullStrategy::Max,
            3 => FillNullStrategy::Min,
            4 => FillNullStrategy::Mean,
            5 => FillNullStrategy::Zero,
            6 => FillNullStrategy::One,
            _ => FillNullStrategy::Zero,
        };
        let new_expr = ctx.inner.fill_null_with_strategy(strategy);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
// ==========================================
// Interpolate
// ==========================================
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_interpolate(
    expr_ptr: *mut ExprContext,
    method: u8 // 0=Linear, 1=Nearest
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let interp_method = match method {
            1 => InterpolationMethod::Nearest,
            _ => InterpolationMethod::Linear,
        };

        let new_expr = ctx.inner.interpolate(interp_method);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// Logic: when(predicate).then(truthy).otherwise(falsy)
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_ternary(
    pred_ptr: *mut ExprContext,
    true_ptr: *mut ExprContext,
    false_ptr: *mut ExprContext
) -> *mut ExprContext {
    ffi_try!({
        let pred = unsafe { Box::from_raw(pred_ptr) };
        let truthy = unsafe { Box::from_raw(true_ptr) };
        let falsy = unsafe { Box::from_raw(false_ptr) };

        let new_expr = ternary_expr(pred.inner, truthy.inner, falsy.inner);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_append(
    self_ptr: *mut ExprContext,
    other_ptr: *mut ExprContext,
    upcast: bool
) -> *mut ExprContext {
    ffi_try!({
        let self_expr = unsafe { Box::from_raw(self_ptr) };
        let other = unsafe { Box::from_raw(other_ptr) };

        let new_expr = self_expr.inner.append(other.inner, upcast);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_extend_constant(
    self_ptr: *mut ExprContext,
    value_ptr: *mut ExprContext,
    n_ptr: *mut ExprContext
) -> *mut ExprContext {
    ffi_try!({
        let self_expr = unsafe { Box::from_raw(self_ptr) };
        let value = unsafe { Box::from_raw(value_ptr) };
        let n = unsafe { Box::from_raw(n_ptr) };

        let new_expr = self_expr.inner.extend_constant(value.inner, n.inner);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_value_counts(
    self_ptr: *mut ExprContext,
    sort: bool,
    parallel : bool,
    name_ptr: *const c_char,
    normalize:bool
) -> *mut ExprContext {
    ffi_try!({
        let self_expr = unsafe { Box::from_raw(self_ptr) };
        let name = ptr_to_str(name_ptr).unwrap();

        let new_expr = self_expr.inner.value_counts(sort,parallel,name,normalize);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}



#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_entropy(
    self_ptr: *mut ExprContext,
    base: f64,
    normalize:bool
) -> *mut ExprContext {
    ffi_try!({
        let self_expr = unsafe { Box::from_raw(self_ptr) };

        let new_expr = self_expr.inner.entropy(base,normalize);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// --- Statistics ---
gen_unary_op!(pl_expr_count, count);
gen_unary_op!(pl_expr_len, len);
gen_unary_op!(pl_expr_median, median);
gen_unary_op_u8!(pl_expr_std, std);
gen_unary_op_u8!(pl_expr_var, var);

// quantile(quantile, interpolation)
// interpolation: "nearest", "higher", "lower", "midpoint", "linear"

// Helper: Map u8 to QuantileMethod
// C# Enum mapping:
// 0 = Nearest, 1 = Higher, 2 = Lower, 3 = Midpoint, 4 = Linear (Default)
fn parse_quantile_method(val: u8) -> QuantileMethod {
    match val {
        0 => QuantileMethod::Nearest,
        1 => QuantileMethod::Higher,
        2 => QuantileMethod::Lower,
        3 => QuantileMethod::Midpoint,
        4 => QuantileMethod::Linear,
        5 => QuantileMethod::Equiprobable,
        _ => QuantileMethod::Nearest
    }

}
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_quantile(
    expr_ptr: *mut ExprContext, 
    quantile: f64, 
    interpol: u8  // Changed from *const c_char
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let method = parse_quantile_method(interpol);

        let new_expr = ctx.inner.quantile(lit(quantile), method);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rolling_quantile(
    expr_ptr: *mut ExprContext,
    quantile: f64,
    interpolation: u8, // Changed from *const c_char, removed _ptr suffix
    window_size_ptr: *const c_char,
    min_periods: usize,
    weights_ptr: *const f64,
    weights_len: usize,
    center: bool
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let window_size_str = ptr_to_str(window_size_ptr).unwrap();
        
        let window_size = parse_fixed_window_size(window_size_str)?;
        
        let method = parse_quantile_method(interpolation);

        // Parse Weights
        let weights = if !weights_ptr.is_null() && weights_len > 0 {
            let slice = unsafe { std::slice::from_raw_parts(weights_ptr, weights_len) };
            Some(slice.to_vec())
        } else {
            None
        };

        let options = RollingOptionsFixedWindow {
            window_size,
            min_samples: min_periods,
            weights,
            center: center,
            fn_params: None
        };

        let new_expr = ctx.inner.rolling_quantile(method, quantile, options);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_rolling_quantile_by(
    expr_ptr: *mut ExprContext,
    quantile: f64,                  
    interpolation: u8,              // Interpolation Enum
    window_size_ptr: *const c_char, 
    min_periods: usize,
    by_ptr: *mut ExprContext,       
    closed: u8                      // Changed from *const c_char to u8
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let by = unsafe { Box::from_raw(by_ptr) };
        
        let window_size_str = ptr_to_str(window_size_ptr).unwrap();
        
        let duration = Duration::parse(window_size_str);
        
        let closed_window = parse_closed_window(closed);
        let method = parse_quantile_method(interpolation);

        let options = RollingOptionsDynamicWindow {
            window_size: duration,
            min_samples: min_periods,
            closed_window,
            fn_params: None, 
        };

        let new_expr = ctx.inner.rolling_quantile_by(
            by.inner,
            method,
            quantile,
            options
        );
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
// --- TopK / BottomK ---

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_top_k(expr_ptr: *mut ExprContext, k: u32) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        // Polars: self.top_k(lit(k))
        let new_expr = ctx.inner.top_k(lit(k));
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_bottom_k(expr_ptr: *mut ExprContext, k: u32) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        // Polars: self.bottom_k(lit(k))
        let new_expr = ctx.inner.bottom_k(lit(k));
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_top_k_by(
    expr_ptr: *mut ExprContext, 
    k: u32, 
    by_ptrs: *const *mut ExprContext, 
    by_len: usize,
    descending_ptr: *const bool,      
    desc_len: usize
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let mut by_exprs = Vec::with_capacity(by_len);
        if by_len > 0 {
            let slice = unsafe { std::slice::from_raw_parts(by_ptrs, by_len) };
            for &p in slice {
                let e = unsafe { Box::from_raw(p) };
                by_exprs.push(e.inner);
            }
        }

        let mut descending = Vec::with_capacity(desc_len);
        if desc_len > 0 {
            let slice = unsafe { std::slice::from_raw_parts(descending_ptr, desc_len) };
            descending.extend_from_slice(slice);
        }

        let new_expr = ctx.inner.top_k_by(lit(k), by_exprs, descending);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_bottom_k_by(
    expr_ptr: *mut ExprContext, 
    k: u32, 
    by_ptrs: *const *mut ExprContext, 
    by_len: usize,
    descending_ptr: *const bool, 
    desc_len: usize
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let mut by_exprs = Vec::with_capacity(by_len);
        if by_len > 0 {
            let slice = unsafe { std::slice::from_raw_parts(by_ptrs, by_len) };
            for &p in slice {
                let e = unsafe { Box::from_raw(p) };
                by_exprs.push(e.inner);
            }
        }

        let mut descending = Vec::with_capacity(desc_len);
        if desc_len > 0 {
            let slice = unsafe { std::slice::from_raw_parts(descending_ptr, desc_len) };
            descending.extend_from_slice(slice);
        }

        let new_expr = ctx.inner.bottom_k_by(lit(k), by_exprs, descending);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_explode(
    expr_ptr: *mut ExprContext,
    empty_as_null: bool,
    keep_nulls: bool
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        
        let options = ExplodeOptions {
            empty_as_null,
            keep_nulls,
        };
        let new_expr = ctx.inner.explode(options);
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn pl_expr_implode(expr: *mut Expr,maintain_order: bool) -> *mut Expr {
    ffi_try!({
        let e = unsafe { Box::from_raw(expr) };
        let new_expr = e.implode(maintain_order);
        Ok(Box::into_raw(Box::new(new_expr)))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_sql(
    sql_ptr: *const c_char
) -> *mut ExprContext {
    ffi_try!({
        let sql_str = ptr_to_str(sql_ptr).unwrap();
        
        let expr = sql_expr(sql_str)?;
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_to_string(
    ptr: *mut ExprContext,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> c_int {
    ffi_try_c_int!({
        if ptr.is_null() || out_ptr.is_null() || out_len.is_null() {
            polars_bail!(ComputeError: "Expr pointer or output pointer is null");
        }
        let ctx = unsafe { &*ptr };
        let s = ctx.inner.to_string();
        unsafe {
            crate::utils::write_utf8_to_raw(s, out_ptr, out_len);
        }
        Ok(0)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn pl_expr_coalesce(
    expr_ptrs: *const *mut ExprContext,
    len: usize,
) -> *mut ExprContext {
    ffi_try!({
        if expr_ptrs.is_null() || len == 0 {
            return Err(PolarsError::ComputeError("coalesce requires at least one expression".into()));
        }

        let exprs = unsafe {consume_exprs_array(expr_ptrs, len)};

        let result_expr = polars::lazy::dsl::coalesce(&exprs);

        Ok(Box::into_raw(Box::new(ExprContext { inner: result_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_set_sorted_flag(
    expr_ptr: *mut ExprContext,
    descending: bool,
    nulls_last: bool 
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };

        let sorted_flag = AExprSorted {
            descending: Some(descending),
            nulls_last: Some(nulls_last),
        };

        let res_expr = ctx.inner.set_sorted_flag(sorted_flag);

        Ok(Box::into_raw(Box::new(ExprContext { inner: res_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_hash(
    expr_ptr: *mut ExprContext,
    k0: u64,
    k1: u64,
    k2: u64,
    k3: u64,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe {Box::from_raw(expr_ptr) };

        // Polars 2.x hashes with one seed (k1..k3 are no longer taken).
        let _ = (k1, k2, k3);
        let res_expr = ctx.inner.hash(k0);

        Ok(Box::into_raw(Box::new(ExprContext { inner: res_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_replace(
    self_ptr: *mut ExprContext,
    old_ptr: *mut ExprContext,
    new_ptr: *mut ExprContext
) -> *mut ExprContext {
    ffi_try!({
        let self_expr = unsafe { Box::from_raw(self_ptr) };
        let old = unsafe { Box::from_raw(old_ptr) };
        let new = unsafe { Box::from_raw(new_ptr) };

        let new_expr = self_expr.inner.replace(old.inner, new.inner);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_replace_strict(
    self_ptr: *mut ExprContext,
    old_ptr: *mut ExprContext,
    new_ptr: *mut ExprContext,
    default_ptr: *mut ExprContext,
    return_dtype_ptr: *mut DataTypeExprContext,
) -> *mut ExprContext {
    ffi_try!({
        let self_expr = unsafe { Box::from_raw(self_ptr) };
        let old = unsafe { Box::from_raw(old_ptr) };
        let new = unsafe { Box::from_raw(new_ptr) };

        let default_opt = if default_ptr.is_null() {
            None
        } else {
            Some(unsafe { Box::from_raw(default_ptr) }.inner)
        };

        let return_dtype_opt = if return_dtype_ptr.is_null() {
            None
        } else {
            Some(unsafe { Box::from_raw(return_dtype_ptr) }.inner)
        };

        let out_expr = self_expr.inner.replace_strict(
            old.inner,
            new.inner,
            default_opt,
            return_dtype_opt,
        );

        Ok(Box::into_raw(Box::new(ExprContext { inner: out_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_cut(
    expr_ptr: *mut ExprContext,
    breaks_ptr: *const f64,
    breaks_len: usize,
    labels_ptr: *const *const c_char,
    labels_len: usize,
    left_closed: bool,
    include_breaks: bool,
) -> *mut ExprContext {
    ffi_try!({
        let expr = unsafe { Box::from_raw(expr_ptr) }.inner;

        let breaks = if breaks_ptr.is_null() || breaks_len == 0 {
            Vec::new()
        } else {
            unsafe { std::slice::from_raw_parts(breaks_ptr, breaks_len) }.to_vec()
        };

        let labels = unsafe { ptr_to_opt_pl_str_vec(labels_ptr, labels_len) };

        let out_expr = expr.cut(breaks, labels, left_closed, include_breaks);

        Ok(Box::into_raw(Box::new(ExprContext { inner: out_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_qcut(
    expr_ptr: *mut ExprContext,
    probs_ptr: *const f64,
    probs_len: usize,
    labels_ptr: *const *const c_char,
    labels_len: usize,
    left_closed: bool,
    allow_duplicates: bool,
    include_breaks: bool,
) -> *mut ExprContext {
    ffi_try!({
        let expr = unsafe { Box::from_raw(expr_ptr) }.inner;

        let probs = if probs_ptr.is_null() || probs_len == 0 {
            Vec::new()
        } else {
            unsafe { std::slice::from_raw_parts(probs_ptr, probs_len) }.to_vec()
        };

        let labels = unsafe { ptr_to_opt_pl_str_vec(labels_ptr, labels_len) };

        let out_expr = expr.qcut(probs, labels, left_closed, allow_duplicates, include_breaks);

        Ok(Box::into_raw(Box::new(ExprContext { inner: out_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_qcut_uniform(
    expr_ptr: *mut ExprContext,
    n_bins: usize,
    labels_ptr: *const *const c_char,
    labels_len: usize,
    left_closed: bool,
    allow_duplicates: bool,
    include_breaks: bool,
) -> *mut ExprContext {
    ffi_try!({
        let expr = unsafe { Box::from_raw(expr_ptr) }.inner;

        let labels = unsafe { ptr_to_opt_pl_str_vec(labels_ptr, labels_len) };

        let out_expr = expr.qcut_uniform(n_bins, labels, left_closed, allow_duplicates, include_breaks);

        Ok(Box::into_raw(Box::new(ExprContext { inner: out_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_cumulative_eval(
    expr_ptr: *mut ExprContext,
    eval_ptr: *mut ExprContext,
    min_samples: usize
) -> *mut ExprContext {
    ffi_try!({
        let expr = unsafe { Box::from_raw(expr_ptr) }.inner;
        let eval = unsafe { Box::from_raw(eval_ptr) }.inner;

        let out_expr = expr.cumulative_eval(eval,min_samples);

        Ok(Box::into_raw(Box::new(ExprContext { inner: out_expr })))
    })
}



#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_ext_to(
    expr_ptr: *mut ExprContext,
    dtype_ptr: *mut DataTypeExprContext,
) -> *mut ExprContext {
    ffi_try!({
        let expr = unsafe { Box::from_raw(expr_ptr) }.inner;
        let dtype = unsafe { Box::from_raw(dtype_ptr) };        
        let out_expr = expr.ext().to(dtype.inner);
        Ok(Box::into_raw(Box::new(ExprContext { inner: out_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_ext_storage(
    expr_ptr: *mut ExprContext,
) -> *mut ExprContext {
    ffi_try!({
        let expr = unsafe { Box::from_raw(expr_ptr) }.inner;
        
        let out_expr = expr.ext().storage();
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: out_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_hist(
    expr_ptr: *mut ExprContext,
    bins_ptr: *mut ExprContext,
    has_bin_count: bool,
    bin_count: usize,
    include_category: bool,
    include_breakpoint: bool,
) -> *mut ExprContext {
    ffi_try!({
        let expr = unsafe { Box::from_raw(expr_ptr) }.inner;

        let bins_opt = if bins_ptr.is_null() {
            None
        } else {
            Some(unsafe { Box::from_raw(bins_ptr) }.inner)
        };

        let bin_count_opt = if has_bin_count {
            Some(bin_count)
        } else {
            None
        };

        let out_expr = expr.hist(
            bins_opt,
            bin_count_opt,
            include_category,
            include_breakpoint,
        );

        Ok(Box::into_raw(Box::new(ExprContext { inner: out_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_clip(
    expr_ptr: *mut ExprContext,
    min_ptr: *mut ExprContext,
    max_ptr: *mut ExprContext
) -> *mut ExprContext {
    ffi_try!({
        let expr = unsafe { Box::from_raw(expr_ptr) }.inner;
        let max = unsafe { Box::from_raw(max_ptr) }.inner;
        let min = unsafe { Box::from_raw(min_ptr) }.inner;

        let out_expr = expr.clip(min,max);

        Ok(Box::into_raw(Box::new(ExprContext { inner: out_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_inspect(
    ptr: *mut ExprContext,
    fmt_ptr: *const c_char,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { &*ptr };
        
        let fmt = if fmt_ptr.is_null() { 
            "{}".to_string() 
        } else { 
            unsafe { CStr::from_ptr(fmt_ptr).to_string_lossy().into_owned() } 
        };

        let output_type = |_: &Schema, f: &Field| crate::utils::known_field(f);

        let new_expr = ctx.inner.clone().map_with_fmt_str(
            move |col: Column| {
                let s_str = format!("{}", col.as_materialized_series());
                
                let out_msg = if fmt.contains("{}") {
                    fmt.replace("{}", &s_str)
                } else {
                    format!("{} {}", fmt, s_str)
                };

                println!("{}", out_msg);
                
                Ok(col)
            },
            output_type,
            "inspect", 
        );

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_repeat(
    value_ptr: *mut ExprContext,
    n_ptr: *mut ExprContext
) -> *mut ExprContext {
    ffi_try!({
        let value_ctx = unsafe { Box::from_raw(value_ptr) };
        let n_ctx = unsafe { Box::from_raw(n_ptr) };
        
        let new_expr = repeat(value_ctx.inner, n_ctx.inner);
        
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}
/// The input unchanged when every non-null value is one of `values` (compared as Int64); otherwise a
/// ComputeError whose message is `message` with its first "{}" replaced by the offending value. Used to report
/// an integer that is not a defined member of a .NET enum before it is mapped to an Enum category.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_require_listed_ints(
    expr_ptr: *mut ExprContext,
    values_ptr: *const i64,
    values_len: usize,
    message_ptr: *const c_char,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let allowed: std::sync::Arc<std::collections::HashSet<i64>> = std::sync::Arc::new(if values_len == 0 {
            std::collections::HashSet::new()
        } else {
            unsafe { from_raw_parts(values_ptr, values_len) }.iter().copied().collect()
        });
        let message: std::sync::Arc<String> = std::sync::Arc::new(
            ptr_to_str(message_ptr).map_err(|e| polars_err!(ComputeError: "invalid message: {}", e))?.to_string(),
        );

        let function = move |c: Column| {
            let as_i64 = c.as_materialized_series().cast(&DataType::Int64)?;
            for v in as_i64.i64()?.iter().flatten() {
                if !allowed.contains(&v) {
                    polars_bail!(ComputeError: "{}", message.replacen("{}", &v.to_string(), 1));
                }
            }
            Ok(c)
        };

        let output_map = |_input_schema: &Schema, input_field: &Field| crate::utils::known_field(input_field);

        let new_expr = ctx.inner.map(function, output_map);

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ---------------------------------------------------------------------------------------------------------------
// .NET arithmetic and ordering kernels (one pass each, no managed callback)
// ---------------------------------------------------------------------------------------------------------------

/// .NET integer division / remainder of one integer width: truncates toward zero (Rust's `/` and `%`); a zero
/// divisor gives null; MIN / -1 wraps, as unchecked .NET arithmetic. Values are computed in bulk (a zero divisor
/// computes a placeholder that is then set to null), and a scalar divisor (a literal) is never broadcast.
macro_rules! dotnet_int_div_rem {
    ($xs:expr, $divisor:expr, $ys:expr, $remainder:expr, $getter:ident, $native:ty, $pl:ty) => {{
        let x = $xs.$getter()?;
        let remainder = $remainder;
        let op = move |l: $native, r: $native| -> $native {
            if r == 0 { 0 } else if remainder { l.wrapping_rem(r) } else { l.wrapping_div(r) }
        };
        match ($divisor, $ys) {
            (Some(scalar), _) => match scalar.extract::<$native>() {
                Some(r) if r != 0 => x.apply_values(|l| op(l, r)).into_series(),
                _ => Series::full_null(x.name().clone(), x.len(), x.dtype()),
            },
            (None, Some(ys)) => {
                let y = ys.$getter()?;
                let safe: ChunkedArray<$pl> = polars_core::prelude::arity::binary_elementwise_values(x, y, |l: $native, r: $native| op(l, r));
                let zeros = y.equal(0);
                if zeros.any() { safe.set(&zeros, None)?.into_series() } else { safe.into_series() }
            }
            (None, None) => unreachable!(),
        }
    }};
}

/// The IEEE quotient of floats of one width, as .NET's `/`. The engine multiplies by the reciprocal of a constant
/// divisor, which rounds twice: 49.0 / 49.0 is then below 1.
macro_rules! dotnet_float_div {
    ($xs:expr, $divisor:expr, $ys:expr, $getter:ident, $native:ty, $pl:ty) => {{
        let x = $xs.$getter()?;
        match ($divisor, $ys) {
            (Some(scalar), _) => match scalar.extract::<$native>() {
                Some(r) => x.apply_values(|l| l / r).into_series(),
                None => Series::full_null(x.name().clone(), x.len(), x.dtype()),
            },
            (None, Some(ys)) => {
                let out: ChunkedArray<$pl> = polars_core::prelude::arity::binary_elementwise_values(x, ys.$getter()?, |l: $native, r: $native| l / r);
                out.with_name(x.name().clone()).into_series()
            }
            (None, None) => unreachable!(),
        }
    }};
}

/// .NET division / remainder over a dividend and a divisor column of one numeric family: integers truncate, floats
/// give the IEEE quotient and C#'s fmod (the dividend's sign), decimals only the remainder, on their scaled values.
fn dotnet_div_rem(a: &Column, b: &Column, remainder: bool) -> PolarsResult<Column> {
    let dtype = polars_core::utils::try_get_supertype(a.dtype(), b.dtype())?;
    let len = broadcast_len([a, b]);
    let a = a.cast(&dtype)?;
    let b = b.cast(&dtype)?;
    let name = a.name().clone();

    let xs = {
        let s = a.as_materialized_series().clone();
        if s.len() == 1 && len != 1 { s.new_from_index(0, len) } else { s }
    };
    // A literal divisor stays a scalar; a column divisor is read as a Series.
    let divisor: Option<AnyValue<'static>> = match b.as_scalar_column() {
        Some(sc) => Some(sc.scalar().value().clone()),
        None if b.len() == 1 && len != 1 => Some(b.get(0)?.into_static()),
        None => None,
    };
    let ys: Option<Series> = if divisor.is_none() { Some(b.as_materialized_series().clone()) } else { None };
    let divisor = divisor.as_ref();
    let ys = ys.as_ref();

    let out: Series = match &dtype {
        DataType::Int8 => dotnet_int_div_rem!(xs, divisor, ys, remainder, i8, i8, Int8Type),
        DataType::Int16 => dotnet_int_div_rem!(xs, divisor, ys, remainder, i16, i16, Int16Type),
        DataType::Int32 => dotnet_int_div_rem!(xs, divisor, ys, remainder, i32, i32, Int32Type),
        DataType::Int64 => dotnet_int_div_rem!(xs, divisor, ys, remainder, i64, i64, Int64Type),
        DataType::UInt8 => dotnet_int_div_rem!(xs, divisor, ys, remainder, u8, u8, UInt8Type),
        DataType::UInt16 => dotnet_int_div_rem!(xs, divisor, ys, remainder, u16, u16, UInt16Type),
        DataType::UInt32 => dotnet_int_div_rem!(xs, divisor, ys, remainder, u32, u32, UInt32Type),
        DataType::UInt64 => dotnet_int_div_rem!(xs, divisor, ys, remainder, u64, u64, UInt64Type),
        DataType::Float32 if !remainder => dotnet_float_div!(xs, divisor, ys, f32, f32, Float32Type),
        DataType::Float64 if !remainder => dotnet_float_div!(xs, divisor, ys, f64, f64, Float64Type),
        DataType::Float32 | DataType::Float64 => {
            let x = xs.cast(&DataType::Float64)?;
            let x = x.f64()?;
            let out: Float64Chunked = match (divisor, ys) {
                (Some(scalar), _) => match scalar.extract::<f64>() {
                    Some(r) => x.apply_values(|l| l % r),
                    None => Float64Chunked::full_null(x.name().clone(), x.len()),
                },
                (None, Some(ys)) => {
                    let y = ys.cast(&DataType::Float64)?;
                    polars_core::prelude::arity::binary_elementwise_values(x, y.f64()?, |l: f64, r: f64| l % r)
                }
                (None, None) => unreachable!(),
            };
            out.into_series().cast(&dtype)?
        }
        DataType::Decimal(precision, scale) => {
            polars_ensure!(remainder, ComputeError: "truncated division is defined for integers");
            let ys = match ys {
                Some(ys) => ys.clone(),
                None => b.as_materialized_series().new_from_index(0, len),
            };
            let (x, y) = (xs.decimal()?.physical().clone(), ys.decimal()?.physical().clone());
            let ca: Int128Chunked = polars_core::prelude::arity::binary_elementwise(&x, &y, |l: Option<i128>, r: Option<i128>| match (l, r) {
                (Some(l), Some(r)) => l.checked_rem(r),
                _ => None,
            });
            ca.into_decimal_unchecked(*precision, *scale).into_series()
        }
        other => polars_bail!(ComputeError: "truncated {} is not defined for {}", if remainder { "remainder" } else { "division" }, other),
    };
    Ok(out.with_name(name).into_column())
}

fn dotnet_div_rem_expr(left_ptr: *mut ExprContext, right_ptr: *mut ExprContext, remainder: bool) -> *mut ExprContext {
    ffi_try!({
        let left = unsafe { Box::from_raw(left_ptr) }.inner;
        let right = unsafe { Box::from_raw(right_ptr) }.inner;
        let new_expr = left.map_many(
            move |cols: &mut [Column]| -> PolarsResult<Column> { dotnet_div_rem(&cols[0], &cols[1], remainder) },
            &[right],
            |_schema: &Schema, fields: &[Field]| -> PolarsResult<Field> {
                // Literal operands carry dynamic types (dyn int / dyn float): resolve them to concrete ones.
                let dtype = polars_core::utils::try_get_supertype(fields[0].dtype(), fields[1].dtype())?.materialize_unknown(false)?;
                Ok(Field::new(fields[0].name().clone(), dtype))
            },
        );
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

/// .NET's Math.Pow (MathF.Pow over two Float32 values): the C library's pow, element by element. The engine's own power
/// takes a constant exponent of 0.5 as a square root ((-inf)^0.5 is NaN and (-0)^0.5 is -0, where pow gives +inf and
/// +0) and small integer ones as repeated products, rounded at every step. Other operands are taken as Float64.
fn dotnet_pow(a: &Column, b: &Column) -> PolarsResult<Column> {
    let len = broadcast_len([a, b]);
    let single = a.dtype() == &DataType::Float32 && b.dtype() == &DataType::Float32;
    let wide = |c: &Column| -> PolarsResult<Series> {
        let s = c.as_materialized_series().cast(&DataType::Float64)?;
        Ok(if s.len() == 1 && len != 1 { s.new_from_index(0, len) } else { s })
    };
    let (x, y) = (wide(a)?, wide(b)?);
    let out: Float64Chunked = polars_core::prelude::arity::binary_elementwise_values(x.f64()?, y.f64()?, |l: f64, r: f64| {
        if single { (l as f32).powf(r as f32) as f64 } else { l.powf(r) }
    });
    let out = out.into_series().with_name(a.name().clone());
    Ok(if single { out.cast(&DataType::Float32)? } else { out }.into_column())
}

/// .NET's Math.Pow of two expressions (see dotnet_pow): Float32 over two Float32 operands, otherwise Float64.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_pow(left_ptr: *mut ExprContext, right_ptr: *mut ExprContext) -> *mut ExprContext {
    ffi_try!({
        let left = unsafe { Box::from_raw(left_ptr) }.inner;
        let right = unsafe { Box::from_raw(right_ptr) }.inner;
        let new_expr = left.map_many(
            |cols: &mut [Column]| -> PolarsResult<Column> { dotnet_pow(&cols[0], &cols[1]) },
            &[right],
            |_schema: &Schema, fields: &[Field]| -> PolarsResult<Field> {
                let single = fields[0].dtype() == &DataType::Float32 && fields[1].dtype() == &DataType::Float32;
                Ok(Field::new(fields[0].name().clone(), if single { DataType::Float32 } else { DataType::Float64 }))
            },
        );
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

/// .NET division (`/`): truncates toward zero over integers, where a zero divisor gives null; the IEEE quotient over
/// floats.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_div(left_ptr: *mut ExprContext, right_ptr: *mut ExprContext) -> *mut ExprContext {
    dotnet_div_rem_expr(left_ptr, right_ptr, false)
}

/// .NET remainder (`%`): the dividend's sign, for integers, floats and decimals; a zero divisor gives null for
/// integers and decimals, NaN for floats.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_rem(left_ptr: *mut ExprContext, right_ptr: *mut ExprContext) -> *mut ExprContext {
    dotnet_div_rem_expr(left_ptr, right_ptr, true)
}

/// The marker the managed side raises as System.DivideByZeroException (Polars.NET.Core ManagedErrorRelay).
const DOTNET_DIVIDE_BY_ZERO: &str = "[[polars-net-divide-by-zero]] Attempted to divide by zero.";

/// What a checked division computes (the IR's DivisionKind, in its declaration order).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CheckedDivision {
    /// The quotient: IEEE over floats, over decimals rounded half away from zero at the result's scale.
    Divide,
    /// The integer quotient truncated toward zero.
    IntegerDivide,
    /// The remainder of the truncated division (the dividend's sign).
    Remainder,
}

impl CheckedDivision {
    fn from_i32(code: i32) -> PolarsResult<Self> {
        Ok(match code {
            0 => Self::Divide,
            1 => Self::IntegerDivide,
            2 => Self::Remainder,
            other => polars_bail!(ComputeError: "invalid division kind: {}", other),
        })
    }
}

/// The length of a function's result over `columns`, as the engine broadcasts: a one-value column (a literal) takes
/// the others' length, zero included (over no rows, `lit(0) % col` has no rows, not one), and only columns all of one
/// value give one.
pub(crate) fn broadcast_len<'a>(columns: impl IntoIterator<Item = &'a Column>) -> usize {
    columns.into_iter().map(Column::len).filter(|&n| n != 1).max().unwrap_or(1)
}

/// A column as a Series of `len` values (a one-value column is repeated).
fn broadcast(c: &Column, len: usize) -> Series {
    let s = c.as_materialized_series();
    if s.len() == 1 && len != 1 { s.new_from_index(0, len) } else { s.clone() }
}

/// Checked division of one integer type: a zero divisor of a non-null dividend fails with the divide-by-zero marker,
/// a quotient out of range (MIN div -1) with the overflow marker; MIN % -1 is 0.
macro_rules! checked_int_division {
    ($xs:expr, $ys:expr, $kind:expr, $getter:ident, $native:ty, $pl:ty) => {{
        polars_ensure!($kind != CheckedDivision::Divide, ComputeError: "checked division of integers is IntegerDivide or Remainder");
        let (mut zero, mut overflow) = (false, false);
        let out: ChunkedArray<$pl> = polars_core::prelude::arity::binary_elementwise($xs.$getter()?, $ys.$getter()?, |l: Option<$native>, r: Option<$native>| {
            match (l, r) {
                (Some(_), Some(0)) => {
                    zero = true;
                    None
                }
                (Some(l), Some(r)) if $kind == CheckedDivision::Remainder => Some(l.wrapping_rem(r)),
                (Some(l), Some(r)) => {
                    let q = l.checked_div(r);
                    overflow |= q.is_none();
                    q
                }
                _ => None,
            }
        });
        polars_ensure!(!zero, ComputeError: "{}", DOTNET_DIVIDE_BY_ZERO);
        polars_ensure!(!overflow, ComputeError: "{}", DOTNET_OVERFLOW);
        out.into_series()
    }};
}

/// Checked division of one floating type: a zero divisor (0 or -0.0) of a non-null dividend fails with the
/// divide-by-zero marker; otherwise IEEE division or the truncated remainder (fmod).
macro_rules! checked_float_division {
    ($xs:expr, $ys:expr, $kind:expr, $getter:ident, $native:ty, $pl:ty) => {{
        polars_ensure!($kind != CheckedDivision::IntegerDivide, ComputeError: "checked integer division is defined for integers");
        let mut zero = false;
        let out: ChunkedArray<$pl> = polars_core::prelude::arity::binary_elementwise($xs.$getter()?, $ys.$getter()?, |l: Option<$native>, r: Option<$native>| {
            match (l, r) {
                (Some(_), Some(r)) if r == 0.0 => {
                    zero = true;
                    None
                }
                (Some(l), Some(r)) if $kind == CheckedDivision::Remainder => Some(l % r),
                (Some(l), Some(r)) => Some(l / r),
                _ => None,
            }
        });
        polars_ensure!(!zero, ComputeError: "{}", DOTNET_DIVIDE_BY_ZERO);
        out.into_series()
    }};
}

/// 10^n in 256 bits (n <= 76).
fn pow10_wide(n: u32) -> ethnum::I256 {
    ethnum::I256::from(10i32).pow(n)
}

/// Checked division of decimals (any scales) into Decimal(precision, scale): Divide is the exact quotient rounded half
/// away from zero at `scale`, Remainder the truncated remainder (the dividend's sign) at `scale` (truncated if
/// narrower). A zero divisor of a non-null dividend fails with the divide-by-zero marker, a result beyond `precision`
/// digits with the overflow marker. Computed in 256 bits: a scaled dividend too large even for them gives a quotient
/// beyond every decimal precision.
fn checked_decimal_division(xs: &Series, ys: &Series, kind: CheckedDivision, precision: usize, scale: usize) -> PolarsResult<Series> {
    polars_ensure!(kind != CheckedDivision::IntegerDivide, ComputeError: "checked integer division is defined for integers");
    let (DataType::Decimal(_, sx), DataType::Decimal(_, sy)) = (xs.dtype(), ys.dtype()) else {
        polars_bail!(ComputeError: "checked decimal division of {} by {}", xs.dtype(), ys.dtype());
    };
    let (sx, sy, so) = (*sx as u32, *sy as u32, scale as u32);
    let limit = pow10_wide(precision as u32);
    let (mut zero, mut overflow) = (false, None::<(i128, i128)>);
    let mut divide = |l: i128, r: i128| -> Option<i128> {
        let operands = (l, r);
        let (l, r) = (ethnum::I256::from(l), ethnum::I256::from(r));
        let result = match kind {
            CheckedDivision::Divide => {
                // q = l * 10^(so + sy - sx) / r, rounded half away from zero.
                let e = (so + sy) as i64 - sx as i64;
                let (num, den) = if e >= 0 { (l.checked_mul(pow10_wide(e as u32)), r) } else { (Some(l), r * pow10_wide((-e) as u32)) };
                num.map(|num| {
                    let (q, rem) = (num / den, num % den);
                    if rem.unsigned_abs() * ethnum::U256::from(2u32) >= den.unsigned_abs() { q + if (num < 0) == (den < 0) { 1 } else { -1 } } else { q }
                })
            }
            _ => {
                // Both at the wider scale, then at the result's.
                let s = sx.max(sy);
                let rem = (l * pow10_wide(s - sx)) % (r * pow10_wide(s - sy));
                if so >= s { rem.checked_mul(pow10_wide(so - s)) } else { Some(rem / pow10_wide(s - so)) }
            }
        };
        match result {
            Some(v) if v.unsigned_abs() < limit.unsigned_abs() => Some(v.as_i128()),
            _ => {
                overflow = overflow.or(Some(operands));
                None
            }
        }
    };
    let out: Int128Chunked = polars_core::prelude::arity::binary_elementwise(xs.decimal()?.physical(), ys.decimal()?.physical(), |l: Option<i128>, r: Option<i128>| {
        match (l, r) {
            (Some(_), Some(0)) => {
                zero = true;
                None
            }
            (Some(l), Some(r)) => divide(l, r),
            _ => None,
        }
    });
    polars_ensure!(!zero, ComputeError: "{}", DOTNET_DIVIDE_BY_ZERO);
    if let Some((l, r)) = overflow {
        // The first value that does not fit, named: the value itself where the division is by 1 (a widening of its scale,
        // as a quotient's dividend is widened), else the quotient or remainder of its operands.
        let what = if r == 1 && sy == 0 && kind == CheckedDivision::Divide {
            format!("The decimal {}", decimal_text(l, sx))
        } else {
            let name = if kind == CheckedDivision::Divide { "quotient" } else { "remainder" };
            format!("The decimal {} of {} by {}", name, decimal_text(l, sx), decimal_text(r, sy))
        };
        return Err(DotNetError {
            kind: 2,
            message: format!(
                "{what} does not fit Decimal({precision}, {scale}), the type the query gives it ({} integer digits and {scale} places), \
                 where System.Decimal holds up to 7.9e28: the engine's decimals are fixed-point. Compute it as a double, or scale \
                 the values down first.",
                precision - scale
            ),
        }
        .raise());
    }
    Ok(out.into_decimal_unchecked(precision, scale).into_series())
}

/// The text of a decimal's unscaled value at `scale` (`-12.50` for -1250 at 2).
fn decimal_text(unscaled: i128, scale: u32) -> String {
    let digits = format!("{:0>width$}", unscaled.unsigned_abs(), width = scale as usize + 1);
    let (integer, fraction) = digits.split_at(digits.len() - scale as usize);
    let sign = if unscaled < 0 { "-" } else { "" };
    if scale == 0 { format!("{sign}{integer}") } else { format!("{sign}{integer}.{fraction}") }
}

/// ANSI SQL's checked division of a dividend by a divisor column (see `pl_expr_checked_div`). Integer and floating
/// operands are taken in their supertype; decimal operands keep their scales and give Decimal(precision, scale).
fn checked_division(a: &Column, b: &Column, kind: CheckedDivision, decimal: Option<(usize, usize)>) -> PolarsResult<Column> {
    let len = broadcast_len([a, b]);
    let name = a.name().clone();
    let out = match decimal {
        Some((precision, scale)) => checked_decimal_division(&broadcast(a, len), &broadcast(b, len), kind, precision, scale)?,
        None => {
            let dtype = polars_core::utils::try_get_supertype(a.dtype(), b.dtype())?.materialize_unknown(false)?;
            let (xs, ys) = (broadcast(&a.cast(&dtype)?, len), broadcast(&b.cast(&dtype)?, len));
            match &dtype {
                DataType::Int8 => checked_int_division!(xs, ys, kind, i8, i8, Int8Type),
                DataType::Int16 => checked_int_division!(xs, ys, kind, i16, i16, Int16Type),
                DataType::Int32 => checked_int_division!(xs, ys, kind, i32, i32, Int32Type),
                DataType::Int64 => checked_int_division!(xs, ys, kind, i64, i64, Int64Type),
                DataType::UInt8 => checked_int_division!(xs, ys, kind, u8, u8, UInt8Type),
                DataType::UInt16 => checked_int_division!(xs, ys, kind, u16, u16, UInt16Type),
                DataType::UInt32 => checked_int_division!(xs, ys, kind, u32, u32, UInt32Type),
                DataType::UInt64 => checked_int_division!(xs, ys, kind, u64, u64, UInt64Type),
                DataType::Float32 => checked_float_division!(xs, ys, kind, f32, f32, Float32Type),
                DataType::Float64 => checked_float_division!(xs, ys, kind, f64, f64, Float64Type),
                other => polars_bail!(ComputeError: "checked division is not defined for {}", other),
            }
        }
    };
    Ok(out.with_name(name).into_column())
}

/// ANSI SQL's division (the IR's CheckedDivide; `kind`: 0 Divide, 1 IntegerDivide, 2 Remainder). Null where an operand
/// is null; a zero divisor of a non-null dividend fails the query with the divide-by-zero marker, a result out of range
/// with the overflow marker. A decimal result has `precision` and `scale` (precision < 0 for other types). The caller
/// nulls the dividend on rows it must not check (the IR's guard).
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_checked_div(left_ptr: *mut ExprContext, right_ptr: *mut ExprContext, kind: i32, precision: i32, scale: i32) -> *mut ExprContext {
    ffi_try!({
        let left = unsafe { Box::from_raw(left_ptr) }.inner;
        let right = unsafe { Box::from_raw(right_ptr) }.inner;
        let kind = CheckedDivision::from_i32(kind)?;
        let decimal = (precision >= 0).then(|| (precision as usize, scale as usize));
        let new_expr = left.map_many(
            move |cols: &mut [Column]| -> PolarsResult<Column> { checked_division(&cols[0], &cols[1], kind, decimal) },
            &[right],
            move |_schema: &Schema, fields: &[Field]| -> PolarsResult<Field> {
                let dtype = match decimal {
                    Some((p, s)) => DataType::Decimal(p, s),
                    // Literal operands carry dynamic types (dyn int / dyn float): resolve them to concrete ones.
                    None => polars_core::utils::try_get_supertype(fields[0].dtype(), fields[1].dtype())?.materialize_unknown(false)?,
                };
                Ok(Field::new(fields[0].name().clone(), dtype))
            },
        );
        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

/// An Int64 key ordering floating values as .NET does (Comparer<double>.Default): NaN before every number,
/// -0.0 equal to 0.0, numbers in numeric order; null stays null. A single integer key, rather than a NaN key
/// plus the value.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_float_order_key(expr_ptr: *mut ExprContext) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let function = move |c: Column| {
            let s = c.as_materialized_series().cast(&DataType::Float64)?;
            let ca: Int64Chunked = polars_core::prelude::arity::unary_elementwise(s.f64()?, |v: Option<f64>| {
                v.map(|x| {
                    if x.is_nan() {
                        i64::MIN
                    } else {
                        // Total order of the IEEE bits: flipping the magnitude bits of negatives makes the signed
                        // integers ascend with the values. -0.0 is 0.0 first; NaN (i64::MIN) is below -inf.
                        let bits = (if x == 0.0 { 0.0f64 } else { x }).to_bits() as i64;
                        if bits < 0 { bits ^ i64::MAX } else { bits }
                    }
                })
            });
            Ok(ca.into_series().with_name(s.name().clone()).into_column())
        };
        let output_map = |_input_schema: &Schema, input_field: &Field| Ok(Field::new(input_field.name().clone(), DataType::Int64));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

/// The marker the managed side raises as System.OverflowException (Polars.NET.Core ManagedErrorRelay).
const DOTNET_OVERFLOW: &str = "[[polars-net-overflow]] Arithmetic operation resulted in an overflow.";

/// The range of an integer data type, as i128.
fn integer_range(dtype: &DataType) -> Option<(i128, i128)> {
    Some(match dtype {
        DataType::Int8 => (i8::MIN as i128, i8::MAX as i128),
        DataType::Int16 => (i16::MIN as i128, i16::MAX as i128),
        DataType::Int32 => (i32::MIN as i128, i32::MAX as i128),
        DataType::Int64 => (i64::MIN as i128, i64::MAX as i128),
        DataType::UInt8 => (0, u8::MAX as i128),
        DataType::UInt16 => (0, u16::MAX as i128),
        DataType::UInt32 => (0, u32::MAX as i128),
        DataType::UInt64 => (0, u64::MAX as i128),
        _ => return None,
    })
}

/// .NET checked narrowing (a checked conversion, or an exact wide sum taken back to its result type): integer values,
/// or decimals and floating values truncated toward zero, as `target`; a value outside its range (or NaN) fails with the
/// overflow marker, or with `null_on_overflow` is null; null stays null.
fn dotnet_checked_narrow(c: Column, target: &DataType, null_on_overflow: bool) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let (min, max) = integer_range(target).ok_or_else(|| polars_err!(ComputeError: "a checked narrowing goes to an integer type, not {}", target))?;
    let wide: Int128Chunked = match s.dtype() {
        DataType::Decimal(_, 0) => s.decimal()?.physical().clone(),
        // i128 division truncates toward zero, as .NET's (int)decimal.
        DataType::Decimal(_, scale) => {
            let unit = 10i128.pow(*scale as u32);
            s.decimal()?.physical().apply_values(|m| m / unit)
        }
        DataType::Int128 => s.i128()?.clone(),
        dt if dt.is_integer() => s.cast(&DataType::Int128)?.i128()?.clone(),
        dt if dt.is_float() => {
            // Truncated toward zero into i128 (which saturates: infinities and huge values land outside every target's
            // range, checked below); NaN, which the cast would take as 0, has no value.
            let mut nan = false;
            let f = s.cast(&DataType::Float64)?;
            let truncated: Int128Chunked = polars_core::prelude::arity::unary_elementwise(f.f64()?, |v: Option<f64>| {
                v.and_then(|v| {
                    nan |= v.is_nan();
                    (!v.is_nan()).then(|| v.trunc() as i128)
                })
            });
            polars_ensure!(null_on_overflow || !nan, ComputeError: "{}", DOTNET_OVERFLOW);
            truncated
        }
        other => polars_bail!(ComputeError: "a checked narrowing is defined for integers, decimals and floats, not {}", other),
    };
    let wide = if null_on_overflow {
        polars_core::prelude::arity::unary_elementwise(&wide, |v: Option<i128>| v.filter(|v| (min..=max).contains(v)))
    } else {
        for arr in wide.downcast_iter() {
            let outside = if polars_arrow::array::Array::null_count(arr) == 0 {
                arr.values().iter().any(|&v| v < min || v > max)
            } else {
                arr.iter().flatten().any(|&v| v < min || v > max)
            };
            polars_ensure!(!outside, ComputeError: "{}", DOTNET_OVERFLOW);
        }
        wide
    };
    Ok(wide.into_series().cast(target)?.with_name(s.name().clone()).into_column())
}

/// .NET checked narrowing of an integer, decimal or floating expression (truncated toward zero) to the integer type of `code`
/// (PlDataTypeKind): element by element, so a group context narrows each group's value. A value outside the range (or
/// NaN) fails the query, or with `null_on_overflow` is null.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_checked_narrow(expr_ptr: *mut ExprContext, code: i32, null_on_overflow: bool) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let target = crate::datatypes::PlDataTypeKind::from_i32(code)
            .map(|kind| kind.to_default_datatype())
            .ok_or_else(|| polars_err!(ComputeError: "invalid DataType code: {}", code))?;
        polars_ensure!(integer_range(&target).is_some(), ComputeError: "a checked narrowing goes to an integer type, not {}", target);
        let output = target.clone();
        let function = move |c: Column| dotnet_checked_narrow(c, &target, null_on_overflow);
        let output_map = move |_input_schema: &Schema, input_field: &Field| Ok(Field::new(input_field.name().clone(), output.clone()));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

/// The marker of an error a LINQ check raises (a cardinality check: First, Single, ElementAt, a scalar subquery's one
/// row): `[[polars-net-raise:<kind>]]<message>`, relayed by Core's ManagedErrorRelay as the .NET exception of the kind
/// (QueryErrorKind's order: 0 InvalidOperation, 1 ArgumentOutOfRange, 2 Overflow, 3 DivideByZero, 4 InvalidCast).
const DOTNET_RAISE: &str = "[[polars-net-raise:";

/// The error of a failed check, as its marker.
#[derive(Clone)]
struct DotNetError {
    kind: i32,
    message: String,
}

impl DotNetError {
    fn raise(&self) -> PolarsError {
        polars_err!(ComputeError: "{}{}]]{}", DOTNET_RAISE, self.kind, self.message)
    }
}

/// .NET's cardinality check of counts (rows of a group or of a subquery): true where a count lies in [`min`, `max`]
/// (no upper bound for None); a null count counts as 0. The first count outside fails with `too_few` or `too_many`.
fn dotnet_assert_count(c: &Column, min: i64, max: Option<i64>, too_few: &DotNetError, too_many: &DotNetError) -> PolarsResult<Column> {
    // The least and the most count, in the column's own type (one vectorized pass each, no widened copy).
    let counts = c.as_materialized_series();
    let least = match counts.min::<i64>()? {
        Some(n) if counts.null_count() > 0 => Some(n.min(0)),
        None if counts.null_count() > 0 => Some(0),
        n => n,
    };
    if least.is_some_and(|n| n < min) {
        return Err(too_few.raise());
    }
    if let Some(most) = max
        && counts.max::<i64>()?.is_some_and(|n| n > most)
    {
        return Err(too_many.raise());
    }
    Ok(BooleanChunked::full(c.name().clone(), true, c.len()).into_column())
}

/// .NET's cardinality check of a count expression, element by element (so the streaming engine runs it): true where
/// the count lies in [`min`, `max`] (no upper bound when `max` is negative), else the query fails with the marker of
/// the error's kind and message (see DOTNET_RAISE).
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_dotnet_assert_count(
    expr_ptr: *mut ExprContext,
    min: i64,
    max: i64,
    too_few_kind: i32,
    too_few_message: *const c_char,
    too_many_kind: i32,
    too_many_message: *const c_char,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let text = |ptr| ptr_to_str(ptr).map(str::to_string).map_err(|e| polars_err!(ComputeError: "invalid message: {}", e));
        let too_few = DotNetError { kind: too_few_kind, message: text(too_few_message)? };
        let too_many = DotNetError { kind: too_many_kind, message: text(too_many_message)? };
        let max = (max >= 0).then_some(max);
        let function = move |c: Column| dotnet_assert_count(&c, min, max, &too_few, &too_many);
        let output_map = |_input_schema: &Schema, input_field: &Field| Ok(Field::new(input_field.name().clone(), DataType::Boolean));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

/// The marker of .NET's InvalidCastException (a checked cast of a value that does not convert), relayed by
/// Core's ManagedErrorRelay with the text after it.
const DOTNET_INVALID_CAST: &str = "[[polars-net-invalid-cast]]";

/// The values as `target` where each converts (null stays null); otherwise a ComputeError naming the first value
/// that does not (text that is no number or date, a value beyond the target's range) after DOTNET_INVALID_CAST.
/// Text as a date, a timestamp or a time of day, read by the ISO 8601 forms row by row after trimming it (a date being
/// the date of a timestamp's text), null where none matches (Samidare's ScalarExprOps.isoTextAs, the same forms); None
/// for any other target. Polars 2.x has no cast
/// of text to these types.
fn iso_text_as(s: &Series, target: &DataType) -> PolarsResult<Option<Series>> {
    use polars_core::chunked_array::temporal::string::StringMethods;
    let trimmed: StringChunked = s.str()?.apply_values(|v| std::borrow::Cow::Borrowed(v.trim()));
    // The first form that reads each row.
    fn first(parsed: Vec<Series>) -> PolarsResult<Series> {
        let mut parsed = parsed.into_iter();
        let mut out = parsed.next().expect("a form");
        for next in parsed {
            let read = out.is_not_null();
            out = out.zip_with(&read, &next)?;
        }
        Ok(out)
    }
    let raise = StringChunked::from_slice(PlSmallStr::EMPTY, &["raise"]);
    // A date alone, or a date and a time after T or a space (seconds and their fraction optional), as a naive timestamp.
    let naive = || -> PolarsResult<Series> {
        let forms = ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M", "%Y-%m-%d"];
        let parsed: PolarsResult<Vec<Series>> = forms
            .iter()
            .map(|f| Ok(trimmed.as_datetime(Some(f), TimeUnit::Microseconds, false, false, None, &raise)?.into_series()))
            .collect();
        first(parsed?)
    };
    Ok(Some(match target {
        // The date of a timestamp's text.
        DataType::Date => naive()?.cast(&DataType::Date)?,
        DataType::Datetime(unit, zone) => naive()?.cast(&DataType::Datetime(*unit, zone.clone()))?,
        DataType::Time => {
            let forms = ["%H:%M:%S%.f", "%H:%M"];
            let times: PolarsResult<Vec<Series>> = forms.iter().map(|f| Ok(trimmed.as_time(Some(f), false)?.into_series())).collect();
            first(times?)?
        },
        _ => return Ok(None),
    }))
}

fn checked_cast(c: Column, target: &DataType) -> PolarsResult<Column> {
    let s = c.as_materialized_series();
    let out = match s.dtype() {
        DataType::String => match iso_text_as(s, target)? {
            Some(parsed) => parsed.with_name(s.name().clone()),
            None => s.cast_with_options(target, CastOptions::NonStrict)?,
        },
        _ => s.cast_with_options(target, CastOptions::NonStrict)?,
    };
    if out.null_count() > s.null_count() {
        let failed = &s.is_not_null() & &out.is_null();
        if let Some(i) = (0..failed.len()).find(|&i| failed.get(i) == Some(true)) {
            let value = s.get(i)?;
            polars_bail!(ComputeError: "{} The value {} of type {} cannot be converted to {}.", DOTNET_INVALID_CAST, value, s.dtype(), target);
        }
    }
    Ok(out.into_column())
}

/// A cast that fails the query on a value it cannot convert, with a message naming the value (see checked_cast). The
/// data type is borrowed.
#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_checked_cast(expr_ptr: *mut ExprContext, dtype_ptr: *mut DataTypeContext) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let target = unsafe { (*dtype_ptr).dtype.clone() };
        let output = target.clone();
        let function = move |c: Column| checked_cast(c, &target);
        let output_map = move |_input_schema: &Schema, input_field: &Field| Ok(Field::new(input_field.name().clone(), output.clone()));
        Ok(Box::into_raw(Box::new(ExprContext { inner: ctx.inner.map(function, output_map) })))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pow_is_the_c_library_pow() {
        let base = Series::new("x".into(), &[Some(f64::NEG_INFINITY), Some(-0.0), Some(1.1), None, Some(4.0)]).into_column();
        let half = Column::new_scalar("e".into(), Scalar::from(0.5f64), 1);
        let out = dotnet_pow(&base, &half).unwrap();
        let out = out.f64().unwrap();
        assert_eq!(out.get(0), Some(f64::INFINITY));
        assert_eq!(out.get(1).map(f64::to_bits), Some(0.0f64.to_bits()));
        assert_eq!(out.get(2).map(f64::to_bits), Some(1.1f64.powf(0.5).to_bits()));
        assert_eq!(out.get(3), None);
        assert_eq!(out.get(4), Some(2.0));
        // Integer exponents: one pow, not repeated products.
        let three = Series::new("e".into(), &[3.0f64; 5]).into_column();
        let cubed = dotnet_pow(&base, &three).unwrap();
        assert_eq!(cubed.f64().unwrap().get(2).map(f64::to_bits), Some(1.1f64.powf(3.0).to_bits()));
        let single = dotnet_pow(&Series::new("x".into(), &[2.5f32]).into_column(), &Series::new("e".into(), &[3.0f32]).into_column()).unwrap();
        assert_eq!(single.dtype(), &DataType::Float32);
        assert_eq!(single.f32().unwrap().get(0), Some(2.5f32.powf(3.0)));
    }

    #[test]
    fn assert_count_is_true_within_the_range_and_raises_the_kind_outside() {
        let few = DotNetError { kind: 0, message: "Sequence contains no elements".into() };
        let many = DotNetError { kind: 1, message: String::new() };
        let counts = Series::new("n".into(), &[Some(1u32), None, Some(2)]).into_column();
        // A null count is 0: below a least of 1.
        let e = dotnet_assert_count(&counts, 1, Some(2), &few, &many).unwrap_err().to_string();
        assert!(e.contains("[[polars-net-raise:0]]Sequence contains no elements"), "{e}");
        let out = dotnet_assert_count(&counts, 0, Some(2), &few, &many).unwrap();
        assert_eq!(out.name().as_str(), "n");
        assert_eq!((0..3).map(|i| out.bool().unwrap().get(i)).collect::<Vec<_>>(), [Some(true); 3]);
        // The bounds themselves are in range; one beyond the most raises the other error.
        assert!(dotnet_assert_count(&counts, 0, Some(1), &few, &many).unwrap_err().to_string().contains("[[polars-net-raise:1]]"));
        let wide = Series::new("n".into(), &[5i64, i64::MAX]).into_column();
        assert!(dotnet_assert_count(&wide, 5, None, &few, &many).is_ok());
        assert!(dotnet_assert_count(&wide, 6, None, &few, &many).is_err());
    }

    #[test]
    fn assert_count_expression_runs_in_a_query() {
        let df = df!["n" => [1u32, 1, 3]].unwrap();
        let few = std::ffi::CString::new("none").unwrap();
        let many = std::ffi::CString::new("more than one").unwrap();
        let check = |max: i64| {
            let ctx = Box::into_raw(Box::new(ExprContext { inner: col("n") }));
            let checked = unsafe { Box::from_raw(pl_expr_dotnet_assert_count(ctx, 1, max, 0, few.as_ptr(), 0, many.as_ptr())) };
            df.clone().lazy().select([checked.inner]).collect()
        };
        assert_eq!(check(3).unwrap().column("n").unwrap().dtype(), &DataType::Boolean);
        assert!(check(1).unwrap_err().to_string().contains("[[polars-net-raise:0]]more than one"));
    }

    #[test]
    fn checked_cast_names_the_first_value_that_does_not_convert() {
        let text = Series::new("a".into(), &[Some("12"), None, Some("7"), Some("x"), Some("y")]);
        let e = checked_cast(text.clone().into_column(), &DataType::Int32).unwrap_err().to_string();
        assert!(e.contains(DOTNET_INVALID_CAST) && e.contains("\"x\"") && !e.contains("\"y\""), "{e}");
        let fine = Series::new("a".into(), &[Some("12"), None, Some("-3")]);
        let out = checked_cast(fine.into_column(), &DataType::Int32).unwrap();
        assert_eq!((0..3).map(|i| out.as_materialized_series().i32().unwrap().get(i)).collect::<Vec<_>>(), [Some(12), None, Some(-3)]);
        // Beyond the target's range: the same failure.
        let wide = Series::new("a".into(), &[1i64, 300]);
        assert!(checked_cast(wide.into_column(), &DataType::Int8).unwrap_err().to_string().contains("300"));
    }

    #[test]
    fn float_division_is_the_quotient_itself() {
        let x: Vec<Option<f64>> = (0..2000).map(|i| if i % 7 == 3 { None } else { Some(i as f64) }).collect();
        let values = Series::new("a".into(), &x);
        for c in [49.0f64, 10.0, 0.1, -7.3, 0.0, f64::INFINITY] {
            let constant = Column::new_scalar("c".into(), Scalar::from(c), x.len());
            let column = Series::new("c".into(), vec![c; x.len()]).into_column();
            for divisor in [constant, Series::new("c".into(), &[c]).into_column(), column] {
                let out = dotnet_div_rem(&values.clone().into_column(), &divisor, false).unwrap();
                assert_eq!(out.name().as_str(), "a");
                let out = out.f64().unwrap();
                for (i, v) in x.iter().enumerate() {
                    assert_eq!(out.get(i).map(f64::to_bits), v.map(|v| (v / c).to_bits()), "{v:?} / {c}");
                }
            }
        }
        let single = Series::new("a".into(), &[41.0f32, 7.0]);
        let out = dotnet_div_rem(&single.into_column(), &Series::new("c".into(), &[41.0f32]).into_column(), false).unwrap();
        assert_eq!(out.dtype(), &DataType::Float32);
        assert_eq!(out.f32().unwrap().get(1), Some(7.0f32 / 41.0));
    }

    fn narrow(values: Series, target: DataType) -> PolarsResult<Series> {
        dotnet_checked_narrow(values.into_column(), &target, false).map(|c| c.as_materialized_series().clone())
    }

    #[test]
    fn checked_narrow_gives_null_outside_the_range_on_request() {
        let values = Series::new("a".into(), &[Some(2.9f64), Some(f64::NAN), Some(256.0), None, Some(-1.0), Some(255.9)]);
        let out = dotnet_checked_narrow(values.into_column(), &DataType::UInt8, true).unwrap();
        let out = out.as_materialized_series();
        assert_eq!(out.dtype(), &DataType::UInt8);
        assert_eq!((0..out.len()).map(|i| out.u8().unwrap().get(i)).collect::<Vec<_>>(), [Some(2), None, None, None, None, Some(255)]);
        let wide = Series::new("a".into(), &[i64::MAX, 7]);
        let out = dotnet_checked_narrow(wide.into_column(), &DataType::Int32, true).unwrap();
        let out = out.as_materialized_series();
        assert_eq!((0..out.len()).map(|i| out.i32().unwrap().get(i)).collect::<Vec<_>>(), [None, Some(7)]);
    }

    fn expect_values(values: Series, target: DataType, expected: &[Option<i64>]) {
        let out = narrow(values, target.clone()).unwrap();
        assert_eq!(out.dtype(), &target);
        assert_eq!(out.name().as_str(), "a");
        let got = out.cast(&DataType::Int64).unwrap();
        let got: Vec<Option<i64>> = (0..got.len()).map(|i| got.i64().unwrap().get(i)).collect();
        assert_eq!(got, expected);
    }

    fn expect_overflow(values: Series, target: DataType) {
        let error = narrow(values, target).unwrap_err().to_string();
        assert!(error.contains(DOTNET_OVERFLOW), "{error}");
    }

    #[test]
    fn checked_narrow_gives_the_target_type() {
        let wide = Int128Chunked::from_slice_options("a".into(), &[Some(5), None, Some(-3)]).into_series();
        expect_values(wide, DataType::Int32, &[Some(5), None, Some(-3)]);
        let decimal = Series::new("a".into(), &[Some(i64::MAX), None, Some(i64::MIN)]).cast(&DataType::Decimal(38, 0)).unwrap();
        expect_values(decimal, DataType::Int64, &[Some(i64::MAX), None, Some(i64::MIN)]);
        // A decimal of any scale is truncated toward zero: -488023.5 → -488023, 2.9 → 2.
        let scaled = Int128Chunked::from_slice_options("a".into(), &[Some(-4_880_235), Some(29), None]).into_decimal_unchecked(38, 1).into_series();
        expect_values(scaled, DataType::Int32, &[Some(-488_023), Some(2), None]);
        expect_values(Series::new("a".into(), &[0i64, 255]), DataType::UInt8, &[Some(0), Some(255)]);
        expect_values(Series::new("a".into(), &[-32768i32, 32767]), DataType::Int16, &[Some(-32768), Some(32767)]);
        // Floating values are truncated toward zero.
        expect_values(Series::new("a".into(), &[Some(2.9f64), None, Some(-2.9)]), DataType::Int32, &[Some(2), None, Some(-2)]);
        expect_values(Series::new("a".into(), &[255.5f32, -0.5]), DataType::UInt8, &[Some(255), Some(0)]);
    }

    #[test]
    fn checked_narrow_fails_outside_the_range() {
        expect_overflow(Series::new("a".into(), &[256i64]), DataType::UInt8);
        expect_overflow(Series::new("a".into(), &[-1i32]), DataType::UInt32);
        expect_overflow(Series::new("a".into(), &[Some(i64::MAX as u64 + 1), None]), DataType::Int64);
        expect_overflow(Series::new("a".into(), &[f64::NAN]), DataType::Int32);
        expect_overflow(Series::new("a".into(), &[f64::NEG_INFINITY]), DataType::Int64);
        expect_overflow(Series::new("a".into(), &[2147483648.0f64]), DataType::Int32);
        expect_overflow(Series::new("a".into(), &[-1.0f32]), DataType::UInt8);
        expect_overflow(Int128Chunked::from_slice("a".into(), &[2_560]).into_decimal_unchecked(38, 1).into_series(), DataType::UInt8);
    }

    #[test]
    fn checked_narrow_expression_has_the_target_type() {
        let df = df!("a" => [Some(1i64), None, Some(-7)]).unwrap();
        let code = crate::datatypes::map_dtype_to_kind(&DataType::Int16) as i32;
        let expr = pl_expr_dotnet_checked_narrow(Box::into_raw(Box::new(ExprContext { inner: col("a") })), code, false);
        assert!(!expr.is_null());
        let expr = unsafe { Box::from_raw(expr) }.inner;
        let mut plan = df.lazy().select([expr]);
        assert_eq!(plan.collect_schema().unwrap().get("a"), Some(&DataType::Int16));
        let out = plan.collect().unwrap();
        let column = out.column("a").unwrap();
        assert_eq!(column.dtype(), &DataType::Int16);
        assert_eq!((0..column.len()).map(|i| column.i16().unwrap().get(i)).collect::<Vec<_>>(), [Some(1), None, Some(-7)]);
    }

    fn divide(a: Series, b: Series, kind: CheckedDivision, decimal: Option<(usize, usize)>) -> PolarsResult<Series> {
        checked_division(&a.into_column(), &b.into_column(), kind, decimal).map(|c| c.as_materialized_series().clone())
    }

    fn as_i64s(s: &Series) -> Vec<Option<i64>> {
        let s = s.cast(&DataType::Int64).unwrap();
        (0..s.len()).map(|i| s.i64().unwrap().get(i)).collect()
    }

    fn decimals(values: &[Option<i128>], precision: usize, scale: usize) -> Series {
        Int128Chunked::from_slice_options("a".into(), values).into_decimal_unchecked(precision, scale).into_series()
    }

    fn unscaled(s: &Series) -> Vec<Option<i128>> {
        let d = s.decimal().unwrap().physical();
        (0..d.len()).map(|i| d.get(i)).collect()
    }

    #[test]
    fn checked_integer_division_truncates() {
        let a = Series::new("a".into(), &[Some(7i32), Some(-7), None, Some(i32::MIN), Some(5)]);
        let b = Series::new("b".into(), &[Some(2i32), Some(2), Some(0), Some(-1), None]);
        assert_eq!(as_i64s(&divide(a.clone(), b.clone(), CheckedDivision::Remainder, None).unwrap()), [Some(1), Some(-1), None, Some(0), None]);
        let out = divide(a.clone(), Series::new("b".into(), &[2i32]), CheckedDivision::IntegerDivide, None).unwrap();
        assert_eq!(out.dtype(), &DataType::Int32);
        assert_eq!(out.name().as_str(), "a");
        assert_eq!(as_i64s(&out), [Some(3), Some(-3), None, Some(i32::MIN as i64 / 2), Some(2)]);
        // 7 % -3 = 1, -7 % 3 = -1 (the dividend's sign); unsigned types too.
        let r = divide(Series::new("a".into(), &[7i64, -7]), Series::new("b".into(), &[-3i64, 3]), CheckedDivision::Remainder, None).unwrap();
        assert_eq!(as_i64s(&r), [Some(1), Some(-1)]);
        let u = divide(Series::new("a".into(), &[255u8, 7]), Series::new("b".into(), &[2u8, 7]), CheckedDivision::IntegerDivide, None).unwrap();
        assert_eq!(as_i64s(&u), [Some(127), Some(1)]);
    }

    #[test]
    fn checked_division_fails_on_zero_only_for_a_value() {
        let error = |r: PolarsResult<Series>| r.unwrap_err().to_string();
        for kind in [CheckedDivision::IntegerDivide, CheckedDivision::Remainder] {
            let e = error(divide(Series::new("a".into(), &[1i64, 2]), Series::new("b".into(), &[1i64, 0]), kind, None));
            assert!(e.contains(DOTNET_DIVIDE_BY_ZERO), "{e}");
            // A null dividend over a zero divisor is null, no error; so is a null divisor.
            let ok = divide(Series::new("a".into(), &[None, Some(4i64)]), Series::new("b".into(), &[Some(0i64), None]), kind, None).unwrap();
            assert_eq!(as_i64s(&ok), [None, None]);
        }
        // A zero literal divisor (one value) of a non-null dividend.
        let e = error(divide(Series::new("a".into(), &[None, Some(1i16)]), Series::new("b".into(), &[0i16]), CheckedDivision::IntegerDivide, None));
        assert!(e.contains(DOTNET_DIVIDE_BY_ZERO), "{e}");
        let e = error(divide(Series::new("a".into(), &[i64::MIN]), Series::new("b".into(), &[-1i64]), CheckedDivision::IntegerDivide, None));
        assert!(e.contains(DOTNET_OVERFLOW), "{e}");
        // Floating zero divisors, -0.0 too, fail; NaN and infinities divide.
        for zero in [0.0f64, -0.0] {
            for kind in [CheckedDivision::Divide, CheckedDivision::Remainder] {
                let e = error(divide(Series::new("a".into(), &[7.5f64]), Series::new("b".into(), &[zero]), kind, None));
                assert!(e.contains(DOTNET_DIVIDE_BY_ZERO), "{e}");
            }
        }
        let e = error(divide(Series::new("a".into(), &[1f32]), Series::new("b".into(), &[0f32]), CheckedDivision::Divide, None));
        assert!(e.contains(DOTNET_DIVIDE_BY_ZERO), "{e}");
        // Empty and all-null columns never fail.
        let empty: [i64; 0] = [];
        assert_eq!(divide(Series::new("a".into(), &empty), Series::new("b".into(), &[0i64]), CheckedDivision::IntegerDivide, None).unwrap().len(), 0);
        let nulls = Series::new_null("a".into(), 3).cast(&DataType::Int64).unwrap();
        assert_eq!(as_i64s(&divide(nulls, Series::new("b".into(), &[0i64]), CheckedDivision::Remainder, None).unwrap()), [None, None, None]);
    }

    #[test]
    fn checked_float_division() {
        let a = Series::new("a".into(), &[Some(7.5f64), Some(-7.5), None, Some(1.0)]);
        let b = Series::new("b".into(), &[Some(2.0f64), Some(2.0), Some(0.0), Some(f64::NAN)]);
        let q = divide(a.clone(), b.clone(), CheckedDivision::Divide, None).unwrap();
        let q: Vec<Option<f64>> = (0..q.len()).map(|i| q.f64().unwrap().get(i)).collect();
        assert_eq!(q[..3], [Some(3.75), Some(-3.75), None]);
        assert!(q[3].unwrap().is_nan());
        let r = divide(a, b, CheckedDivision::Remainder, None).unwrap();
        let r: Vec<Option<f64>> = (0..r.len()).map(|i| r.f64().unwrap().get(i)).collect();
        assert_eq!(r[..3], [Some(1.5), Some(-1.5), None]);
        let f = divide(Series::new("a".into(), &[1f32]), Series::new("b".into(), &[4f32]), CheckedDivision::Divide, None).unwrap();
        assert_eq!(f.dtype(), &DataType::Float32);
        assert!(divide(Series::new("a".into(), &[1f64]), Series::new("b".into(), &[4f64]), CheckedDivision::IntegerDivide, None).is_err());
        assert!(divide(Series::new("a".into(), &[1i64]), Series::new("b".into(), &[4i64]), CheckedDivision::Divide, None).is_err());
    }

    #[test]
    fn checked_decimal_division_rounds_half_away_from_zero() {
        // 1.00 / 3 at scale 6 = 0.333333; 2 / 3 at scale 0 = 1; -2 / 3 = -1; 5 / 2 = 3; -5 / 2 = -3; 1 / 4 = 0.
        let a = decimals(&[Some(100), Some(200), Some(-200), Some(500), Some(-500), Some(100), None], 5, 2);
        let b = decimals(&[Some(3), Some(3), Some(3), Some(2), Some(2), Some(4), Some(0)], 10, 0);
        let q = divide(a.clone(), b.clone(), CheckedDivision::Divide, Some((9, 6))).unwrap();
        assert_eq!(q.dtype(), &DataType::Decimal(9, 6));
        assert_eq!(unscaled(&q), [Some(333_333), Some(666_667), Some(-666_667), Some(2_500_000), Some(-2_500_000), Some(250_000), None]);
        let q0 = divide(a.clone(), b.clone(), CheckedDivision::Divide, Some((10, 0))).unwrap();
        assert_eq!(unscaled(&q0), [Some(0), Some(1), Some(-1), Some(3), Some(-3), Some(0), None]);
        // A divisor of a finer scale than the result: 1 / 0.003 = 333.33 at scale 2.
        let fine = divide(decimals(&[Some(1)], 3, 0), decimals(&[Some(3)], 4, 3), CheckedDivision::Divide, Some((10, 2))).unwrap();
        assert_eq!(unscaled(&fine), [Some(33_333)]);
        // Beyond the result's precision: Overflow, naming the operands; the largest values still divide in 256 bits.
        let e = divide(decimals(&[Some(99_999)], 5, 2), decimals(&[Some(1)], 5, 4), CheckedDivision::Divide, Some((6, 2))).unwrap_err().to_string();
        assert!(e.contains("[[polars-net-raise:2]]The decimal quotient of 999.99 by 0.0001 does not fit Decimal(6, 2), the type the query gives it (4 integer digits and 2 places)"), "{e}");
        let max = 10i128.pow(38) - 1;
        let big = divide(decimals(&[Some(max)], 38, 0), decimals(&[Some(max)], 38, 0), CheckedDivision::Divide, Some((38, 37))).unwrap();
        assert_eq!(unscaled(&big), [Some(10i128.pow(37))]);
        let e = divide(decimals(&[Some(max)], 38, 0), decimals(&[Some(1)], 38, 38), CheckedDivision::Divide, Some((38, 38))).unwrap_err().to_string();
        assert!(e.contains("[[polars-net-raise:2]]The decimal quotient of 99999999999999999999999999999999999999 by 0.00000000000000000000000000000000000001 does not fit"), "{e}");
        // A widening of the scale (a division by 1) names the value alone.
        let e = divide(decimals(&[Some(1), Some(-3_333_333_333_332_666_666_666_666_667)], 38, 6), decimals(&[Some(1)], 1, 0), CheckedDivision::Divide, Some((38, 18))).unwrap_err().to_string();
        assert!(e.contains("[[polars-net-raise:2]]The decimal -3333333333332666666666.666667 does not fit Decimal(38, 18), the type the query gives it (20 integer digits and 18 places)"), "{e}");
        assert!(!e.contains('\n'), "one line: {e}");
        // Remainder at the wider scale: 7.5 % 2 = 1.5, -7.5 % 2 = -1.5, 7.5 % 0.4 = 0.3.
        let r = divide(decimals(&[Some(75), Some(-75), Some(75)], 3, 1), decimals(&[Some(2), Some(2), Some(0)], 3, 0), CheckedDivision::Remainder, Some((3, 1)));
        assert!(r.unwrap_err().to_string().contains(DOTNET_DIVIDE_BY_ZERO));
        let mixed = divide(decimals(&[Some(75), Some(-75)], 3, 1), decimals(&[Some(2), Some(2)], 3, 0), CheckedDivision::Remainder, Some((3, 1))).unwrap();
        assert_eq!(unscaled(&mixed), [Some(15), Some(-15)]);
        let r = divide(decimals(&[Some(75), Some(-75), Some(75)], 3, 1), decimals(&[Some(20), Some(20), Some(4)], 3, 1), CheckedDivision::Remainder, Some((3, 1))).unwrap();
        assert_eq!(unscaled(&r), [Some(15), Some(-15), Some(3)]);
    }
}
