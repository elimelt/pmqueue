//! The inside of the crate, for benchmarks and fuzzing only. Not part of the
//! API: it exists only with `--cfg pmqueue_internals` or `--cfg fuzzing`.
#![allow(missing_docs)]

#[cfg(pmqueue_internals)]
pub mod bench;
#[cfg(fuzzing)]
pub mod fuzz;
