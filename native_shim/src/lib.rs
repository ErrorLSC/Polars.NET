#[macro_use]
mod error;
mod utils;
mod types;
mod expr;
mod pl_io;
mod eager;
mod lazy;
mod udf;
mod selectors;
mod sql;
mod series;
mod datatypes;
mod schema;
mod categories;
mod config;
mod ooc;

/// Polars' out-of-core memory accounting: every allocation of the native library counted (on the system allocator, glibc
/// malloc on Linux, as before), so that the streaming engine's sorts, joins and group-bys spill to disk when the memory in
/// use passes the budget (POLARS_OOC_MEMORY_BUDGET_*: 80% of the memory the process may use) instead of growing until the
/// process is out of memory. Without it the engine counts nothing and never spills. Python Polars installs the same.
#[global_allocator]
static ALLOC: polars_ooc::Allocator = polars_ooc::Allocator;



