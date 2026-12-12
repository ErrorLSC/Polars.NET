//! Polars.NET's own native memory (its buffer pool, outside this library's allocator) in Polars' out-of-core
//! accounting: the host mirrors what it holds as memory reservations of the memory manager, which count as memory in
//! use, so the streaming engine spills its data to make room for it too.
//!
//! The mirror is a stack of reservations of one chunk size each (a reservation cannot shrink): it grows by whole
//! chunks, only where the caller may block (a reservation over the budget waits while the engine spills), and
//! shrinks by whole chunks anywhere, without blocking. The mutex is held only to push and pop, never across a
//! reservation, so a shrink (from a release callback on a spill thread, say) never waits for a grow.

use std::ffi::c_int;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use polars_async::ASYNC;
use polars_ooc::{MemoryReservation, memory_manager};

struct Chunk {
    bytes: u64,
    _reservation: MemoryReservation,
}

static MIRROR: Mutex<Vec<Chunk>> = Mutex::new(Vec::new());
static MIRRORED_BYTES: AtomicU64 = AtomicU64::new(0);

/// Moves the host's reservations toward `target` bytes in whole chunks of `chunk` bytes, ending at most `target`
/// and less than one chunk below it: grows only when `may_block` is non-zero (spilling until the reservations fit in
/// the budget, or nothing more can be spilled), shrinks always. Returns the bytes reserved for the host after it.
/// Never fails: on a panic it returns what is reserved (and reports no error).
#[unsafe(no_mangle)]
pub extern "C" fn pl_ooc_host_reach(target: u64, chunk: u64, may_block: c_int) -> u64 {
    let _ = catch_unwind(AssertUnwindSafe(|| reach(target, chunk.max(1), may_block != 0)));
    MIRRORED_BYTES.load(Ordering::Relaxed)
}

/// The bytes reserved for the host now.
#[unsafe(no_mangle)]
pub extern "C" fn pl_ooc_host_reserved() -> u64 {
    MIRRORED_BYTES.load(Ordering::Relaxed)
}

/// The bytes this library's allocator counts as in use now (Polars' estimate; reservations not included).
#[unsafe(no_mangle)]
pub extern "C" fn pl_ooc_memory_usage() -> u64 {
    polars_ooc::estimate_memory_usage()
}

fn reach(target: u64, chunk: u64, may_block: bool) {
    let mut freed = Vec::new();
    let wanted = {
        let mut chunks = MIRROR.lock().unwrap_or_else(|e| e.into_inner());
        let mut total = MIRRORED_BYTES.load(Ordering::Relaxed);
        while total > target {
            let Some(c) = chunks.pop() else { break };
            total -= c.bytes;
            freed.push(c);
        }
        MIRRORED_BYTES.store(total, Ordering::Relaxed);
        (target - total) / chunk
    };
    drop(freed); // the reservations go back outside the lock
    if !may_block || wanted == 0 {
        return;
    }
    let reserved: Vec<Chunk> = ASYNC.block_in_place_on(async {
        let mut reserved = Vec::with_capacity(wanted as usize);
        for _ in 0..wanted {
            reserved.push(Chunk {
                bytes: chunk,
                _reservation: memory_manager().reserve(chunk).await,
            });
        }
        reserved
    });
    let mut chunks = MIRROR.lock().unwrap_or_else(|e| e.into_inner());
    MIRRORED_BYTES.fetch_add(wanted * chunk, Ordering::Relaxed);
    chunks.extend(reserved);
}
