//! Shared by the integration tests.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::Duration;

use pmqueue::{Durability, Message, Options, Queue};

/// Long enough that only a hang gets there, even on a busy machine.
pub const FOREVER: Duration = Duration::from_secs(60);

/// A file name in a directory of its own, which goes away with this.
pub struct Temp {
    dir: tempfile::TempDir,
}

impl Temp {
    pub fn new() -> Temp {
        Temp { dir: tempfile::tempdir().unwrap() }
    }

    pub fn path(&self) -> PathBuf {
        self.file("queue.pmq")
    }

    pub fn file(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }
}

/// Options for tests that are not about power loss: no syncs, and patience
/// with a slow machine.
pub fn fast() -> Options {
    Options::new().durability(Durability::Os).ack_durability(Durability::Os).busy_timeout(FOREVER)
}

pub fn file_len(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().len()
}

pub fn text(m: &Message) -> String {
    String::from_utf8(m.to_vec()).unwrap()
}

/// Pops everything that is available now, as text.
pub fn drain(queue: &Queue) -> Vec<String> {
    queue.pop_batch(usize::MAX).unwrap().iter().map(text).collect()
}

/// A small random number generator (xorshift), so that a failure can be
/// repeated from the seed.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// A number from 0 up to but not including `n`.
    pub fn below(&mut self, n: usize) -> usize {
        ((self.next() >> 32) % n as u64) as usize
    }

    pub fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| (self.next() >> 56) as u8).collect()
    }
}

/// Runs `f` and fails if it doesn't come back, instead of hanging the build.
pub fn must_finish<T: Send + 'static>(what: &str, f: impl FnOnce() -> T + Send + 'static) -> T {
    must_finish_within(2 * FOREVER, what, f)
}

pub fn must_finish_within<T: Send + 'static>(
    limit: Duration,
    what: &str,
    f: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (tx, rx) = channel();
    let thread = std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    match rx.recv_timeout(limit) {
        Ok(result) => result,
        Err(RecvTimeoutError::Timeout) => panic!("{what} hangs"),
        Err(RecvTimeoutError::Disconnected) => match thread.join() {
            Err(panic) => std::panic::resume_unwind(panic),
            Ok(()) => unreachable!("the result was sent"),
        },
    }
}
