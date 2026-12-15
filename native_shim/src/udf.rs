use polars::prelude::*;
use polars_arrow::ffi;
use polars_plan::prelude::{FunctionFlags, FunctionOptions};
use crate::{types::{ DataTypeContext, ExprContext}, utils::consume_exprs_array};
use std::{sync::Arc};
use polars_arrow::datatypes::Field as ArrowField;
use std::ffi::{CStr,c_void};

/// Aligns a UDF result with a declared Enum / Categorical output type. A managed UDF hands such values back
/// in a plain form (an enum's member names); without the cast the column would not have the dtype the plan
/// declared for it.
fn align_to_declared(s: Series, declared: &DataType) -> PolarsResult<Series> {
    match declared {
        DataType::Enum(_, _) | DataType::Categorical(_, _) if s.dtype() != declared => s.strict_cast(declared),
        _ => Ok(s),
    }
}

// Define Cleanup Callback
type CleanupCallback = extern "C" fn(*mut c_void);

impl Drop for CSharpUdf {
    fn drop(&mut self) {
        (self.cleanup)(self.user_data);
    }
}

type UdfCallback = extern "C" fn(
    *const ffi::ArrowArray, 
    *const ffi::ArrowSchema, 
    *mut ffi::ArrowArray, 
    *mut ffi::ArrowSchema,
    *mut std::os::raw::c_char
) -> i32;

#[derive(Clone)]
struct CSharpUdf {
    callback: UdfCallback,
    cleanup: CleanupCallback, 
    user_data: *mut c_void,   
}

unsafe impl Send for CSharpUdf {}
unsafe impl Sync for CSharpUdf {}

impl CSharpUdf {
    fn call(&self, s: Series) -> PolarsResult<Option<Series>> {
        let s = s.rechunk();
        let array = s.to_arrow(0, CompatLevel::newest());
        
        let field = ArrowField::new("".into(), array.dtype().clone(), true);
        
        let c_array_in = ffi::export_array_to_c(array);
        let c_schema_in = ffi::export_field_to_c(&field);

        let mut c_array_out = ffi::ArrowArray::empty();
        let mut c_schema_out = ffi::ArrowSchema::empty();

        let mut error_msg_buf = [0u8; 1024]; 
        let error_ptr = error_msg_buf.as_mut_ptr() as *mut std::os::raw::c_char;

        let status = (self.callback)(&c_array_in, &c_schema_in, &mut c_array_out, &mut c_schema_out, error_ptr);
        if status != 0 {
            let msg = unsafe { CStr::from_ptr(error_ptr).to_string_lossy().into_owned() };
            return Err(PolarsError::ComputeError(format!("C# UDF Failed: {}", msg).into()));
        }
        let out_field = unsafe { ffi::import_field_from_c(&c_schema_out).map_err(|e| PolarsError::ComputeError(e.to_string().into()))? };
        let out_array = unsafe { ffi::import_array_from_c(c_array_out, out_field.dtype.clone()).map_err(|e| PolarsError::ComputeError(e.to_string().into()))? };

        let out_series = crate::series::series::series_from_arrow_with_metadata(
            s.name().clone(),
            out_array,
            out_field.metadata.clone(),
        )?;
        
        Ok(Some(out_series))
    }
}


#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_map(
    expr_ptr: *mut ExprContext,
    callback: UdfCallback,
    output_type_ptr: *mut DataTypeContext,
    cleanup: CleanupCallback,
    user_data: *mut c_void 
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let udf = Arc::new(CSharpUdf { callback,cleanup,user_data });
        let target_dtype = unsafe { &(*output_type_ptr).dtype };
        let target_dtype_owned = target_dtype.clone();
        let declared_dtype = target_dtype.clone();

        let output_map = move |_input_schema: &Schema, input_field: &Field| -> PolarsResult<Field> {
            match &target_dtype_owned {
                // Unknown means keep Identity
                DataType::Unknown(_) => crate::utils::known_field(input_field),
                
                known_dtype => Ok(Field::new(input_field.name().clone(), known_dtype.clone())),
            }
        };

        let new_expr = ctx.inner.map(
            move |c| {
                // Column -> Series
                let s = c.as_materialized_series().clone();
                
                // Call C# UDF
                let res_series_opt = udf.call(s)?;
                
                // Unwrap Option (C# UDF must return a Series)
                let out_s = res_series_opt.expect("C# UDF returned None");
                
                // Series -> Column
                Ok(align_to_declared(out_s, &declared_dtype)?.into_column())
            }, 
            output_map
        );

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_apply(
    expr_ptr: *mut ExprContext,
    callback: UdfCallback,
    output_type_ptr: *mut DataTypeContext,
    cleanup: CleanupCallback,
    user_data: *mut c_void,
    returns_scalar: bool,
) -> *mut ExprContext {
    ffi_try!({
        let ctx = unsafe { Box::from_raw(expr_ptr) };
        let udf = Arc::new(CSharpUdf { callback, cleanup, user_data });
        let target_dtype = unsafe { &(*output_type_ptr).dtype };
        let target_dtype_owned = target_dtype.clone();
        let declared_dtype = target_dtype.clone();

        let output_map = move |_input_schema: &Schema, input_field: &Field| -> PolarsResult<Field> {
            match &target_dtype_owned {
                // Unknown means keep Identity
                DataType::Unknown(_) => crate::utils::known_field(input_field),
                
                known_dtype => Ok(Field::new(input_field.name().clone(), known_dtype.clone())),
            }
        };

        let options = FunctionOptions::groupwise().with_flags(|mut f| {
            f.set(FunctionFlags::RETURNS_SCALAR, returns_scalar);
            f
        });

        let f = BaseColumnUdf::new(
            move |c: &mut [Column]| {
                let s = c[0].as_materialized_series().clone();
                let res_series_opt = udf.call(s)?;
                let out_s = res_series_opt.expect("C# UDF returned None");
                Ok(align_to_declared(out_s, &declared_dtype)?.into_column())
            },
            move |schema: &Schema, fields: &[Field]| output_map(schema, &fields[0]),
        );

        let new_expr = Expr::AnonymousFunction {
            input: vec![ctx.inner],
            function: new_column_udf(f),
            options,
            fmt_str: Box::new(PlSmallStr::EMPTY),
        };

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

// ==========================================
// Expr Map Many (Multiple Inputs -> Single Output)
// ==========================================

//Define C# Callback for multi-column mapping
type MultiUdfCallback = extern "C" fn(
    num_args: usize,
    in_arrays: *const *const ffi::ArrowArray,
    in_schemas: *const *const ffi::ArrowSchema,
    out_array: *mut ffi::ArrowArray,
    out_schema: *mut ffi::ArrowSchema,
    user_data: *mut c_void,
    error_buf: *mut std::os::raw::c_char,   
    error_buf_len: usize,
) -> i32;

#[derive(Clone)]
struct CSharpMultiUdf {
    callback: MultiUdfCallback,
    cleanup: CleanupCallback,
    user_data: *mut c_void,
}

unsafe impl Send for CSharpMultiUdf {}
unsafe impl Sync for CSharpMultiUdf {}

impl Drop for CSharpMultiUdf {
    fn drop(&mut self) {
        if !self.user_data.is_null() {
            (self.cleanup)(self.user_data);
        }
    }
}

impl CSharpMultiUdf {
    fn call(&self, cols: &mut [Column]) -> PolarsResult<Column> {
        let num_args = cols.len();
        
        let mut array_ptrs = Vec::with_capacity(num_args);
        let mut schema_ptrs = Vec::with_capacity(num_args);

        // Convert all input Columns to Arrow C Data Pointers
        for col in cols.iter() {
            let s = col.as_materialized_series().rechunk();
            let array = s.to_arrow(0, CompatLevel::newest());
            let field = ArrowField::new("".into(), array.dtype().clone(), true);
            
            // Allocate C structs on the heap to get stable pointers
            let c_array = Box::into_raw(Box::new(ffi::export_array_to_c(array)));
            let c_schema = Box::into_raw(Box::new(ffi::export_field_to_c(&field)));
            
            array_ptrs.push(c_array as *const ffi::ArrowArray);
            schema_ptrs.push(c_schema as *const ffi::ArrowSchema);
        }

        // Prepare output structures
        let mut out_array = ffi::ArrowArray::empty();
        let mut out_schema = ffi::ArrowSchema::empty();

        // Call C#
        let mut error_buf: [std::os::raw::c_char; 1024] = [0; 1024];

        let res_code = (self.callback)(
            num_args,
            array_ptrs.as_ptr(),
            schema_ptrs.as_ptr(),
            &mut out_array,
            &mut out_schema,
            self.user_data,
            error_buf.as_mut_ptr(),
            1024,
        );

        // Free the allocated pointers for inputs
        for (arr_ptr, schema_ptr) in array_ptrs.into_iter().zip(schema_ptrs.into_iter()) {
            unsafe {
                let _ = Box::from_raw(arr_ptr as *mut ffi::ArrowArray);
                let _ = Box::from_raw(schema_ptr as *mut ffi::ArrowSchema);
            }
        }

        // Handle Error
        if res_code != 0 {
            let error_msg = unsafe {
                std::ffi::CStr::from_ptr(error_buf.as_ptr())
                    .to_string_lossy()
                    .into_owned()
            };
            return Err(PolarsError::ComputeError(
                format!("C# Multi-Column UDF failed: {}", error_msg).into(),
            ));
        }

        // Convert Output Arrow C Data back to Polars Column
        unsafe {
            let out_field = ffi::import_field_from_c(&out_schema)?;
            let out_arr = ffi::import_array_from_c(out_array, out_field.dtype.clone())?;
            
            let out_series = Series::try_from((&out_field, out_arr))?; 
            
            Ok(out_series.into_column())
        }
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_map_many(
    base_expr_ptr: *mut ExprContext,
    args_ptr: *const *mut ExprContext,
    args_len: usize,
    callback: MultiUdfCallback,
    output_type_ptr: *mut DataTypeContext,
    cleanup: CleanupCallback,
    user_data: *mut c_void,
) -> *mut ExprContext {
    ffi_try!({
        // Consume base Expr
        let base_ctx = unsafe { Box::from_raw(base_expr_ptr) };
        // Consume additional arguments
        let args = unsafe { consume_exprs_array(args_ptr, args_len) };
        
        let udf = Arc::new(CSharpMultiUdf { callback, cleanup, user_data });
        
        // Clone output dtype for the schema closure
        let target_dtype_owned = unsafe { (*output_type_ptr).dtype.clone() };
        let declared_dtype = target_dtype_owned.clone();

        let new_expr = base_ctx.inner.map_many(
            move |cols: &mut [Column]| -> PolarsResult<Column> {
                let out = udf.call(cols)?;
                Ok(align_to_declared(out.as_materialized_series().clone(), &declared_dtype)?.into_column())
            },
            &args,
            move |_schema: &Schema, _fields: &[Field]| -> PolarsResult<Field> {
                // Return schema definition for optimizer
                match &target_dtype_owned {
                    DataType::Unknown(_) => Ok(Field::new("output".into(), DataType::Unknown(Default::default()))),
                    known => Ok(Field::new("output".into(), known.clone()))
                }
            }
        );

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn pl_expr_apply_many(
    base_expr_ptr: *mut ExprContext,
    args_ptr: *const *mut ExprContext,
    args_len: usize,
    callback: MultiUdfCallback,
    output_type_ptr: *mut DataTypeContext,
    cleanup: CleanupCallback,
    user_data: *mut c_void,
    returns_scalar: bool,
) -> *mut ExprContext {
    ffi_try!({
        // Consume base Expr
        let base_ctx = unsafe { Box::from_raw(base_expr_ptr) };
        // Consume additional arguments
        let args = unsafe { consume_exprs_array(args_ptr, args_len) };
        
        let udf = Arc::new(CSharpMultiUdf { callback, cleanup, user_data });
        
        // Clone output dtype for the schema closure
        let target_dtype_owned = unsafe { (*output_type_ptr).dtype.clone() };
        let declared_dtype = target_dtype_owned.clone();

        let mut input = vec![base_ctx.inner];
        input.extend(args);

        let options = FunctionOptions::groupwise().with_flags(|mut f| {
            f.set(FunctionFlags::RETURNS_SCALAR, returns_scalar);
            f
        });

        let function = BaseColumnUdf::new(
            move |cols: &mut [Column]| -> PolarsResult<Column> {
                let out = udf.call(cols)?;
                Ok(align_to_declared(out.as_materialized_series().clone(), &declared_dtype)?.into_column())
            },
            move |_schema: &Schema, _fields: &[Field]| -> PolarsResult<Field> {
                // Return schema definition for optimizer
                match &target_dtype_owned {
                    DataType::Unknown(_) => Ok(Field::new("output".into(), DataType::Unknown(Default::default()))),
                    known => Ok(Field::new("output".into(), known.clone()))
                }
            }
        );

        let new_expr = Expr::AnonymousFunction {
            input,
            function: new_column_udf(function),
            options,
            fmt_str: Box::new(PlSmallStr::EMPTY),
        };

        Ok(Box::into_raw(Box::new(ExprContext { inner: new_expr })))
    })
}

