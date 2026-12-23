//! An embedded, durable message queue in a single file. Like SQLite, but for
//! queues: a library, not a server.
//!
//! ```
//! # let dir = tempfile::tempdir()?;
//! # let path = dir.path().join("jobs.pmq");
//! use std::time::Duration;
//! use pmqueue::Queue;
//!
//! let queue = Queue::open(path)?;
//! queue.push("resize 42.png")?; // on disk when this returns
//!
//! // Borrow a message. If we crash before `ack`, somebody else gets it.
//! if let Some(job) = queue.claim(Duration::from_secs(30))? {
//!     assert_eq!(job.payload(), b"resize 42.png");
//!     job.ack()?;
//! }
//! assert!(queue.is_empty()?);
//! # Ok::<(), pmqueue::Error>(())
//! ```
//!
//! What to know:
//!
//! - **Durability** is explicit. By default every call is synced to disk before
//!   it returns; see [`Durability`] and [`Options`]. Use
//!   [`push_batch`](Queue::push_batch), or several threads, to make one sync
//!   cover many messages.
//! - **Delivery** is at least once with [`claim`](Queue::claim) and
//!   [`ack`](Delivery::ack), or at most once with [`pop`](Queue::pop).
//! - **Order** is first in, first out. Messages that are delivered again go
//!   first.
//! - **Sharing**: a [`Queue`] works from many threads, and many processes can
//!   have the file open. Keep the file on a local file system.
//! - **Space** is reused as messages are acknowledged.

#[cfg(not(unix))]
compile_error!("pmqueue supports Unix-like systems only, for now");

mod commit;
mod engine;
mod error;
#[cfg(all(test, not(loom)))]
mod exhaustive_tests;
mod format;
pub mod legacy;
#[cfg(all(test, loom))]
mod loom_tests;
mod message;
#[cfg(any(test, fuzzing, kani))]
mod proofs;
mod queue;
mod storage;
mod sync;

#[cfg(any(test, fuzzing))]
mod crash_tests;
#[cfg(any(fuzzing, pmqueue_internals))]
#[doc(hidden)]
pub mod internals;
#[cfg(any(test, fuzzing, pmqueue_internals))]
#[cfg_attr(not(test), allow(dead_code))]
mod sim;

pub use engine::{Receipt, Stats};
pub use error::{Error, Result};
pub use message::{Message, NewMessage};
pub use queue::{Delivery, Durability, Options, Queue};

/// The sources of nondeterminism, in one place so that a crash test can be
/// replayed from its seed.
mod env {
    #[cfg(not(any(test, fuzzing)))]
    pub(crate) fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64)
    }

    #[cfg(not(any(test, fuzzing)))]
    pub(crate) fn random() -> u64 {
        use std::hash::{BuildHasher, Hasher};
        std::collections::hash_map::RandomState::new().build_hasher().finish()
    }

    #[cfg(any(test, fuzzing))]
    pub(crate) use crate::sim::env::{now_ms, random};
}

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
