//! What threads share, from the standard library, or from `loom` when it checks
//! every order in which threads can run.

#[cfg(all(test, loom))]
pub(crate) use loom::{
    sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
    sync::{Condvar, Mutex, MutexGuard},
    thread::{self, Thread},
};
#[cfg(not(all(test, loom)))]
pub(crate) use std::{
    sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
    sync::{Condvar, Mutex, MutexGuard},
    thread::{self, Thread},
};

/// Something that happens once, and that any number of threads can wait for.
#[cfg(not(all(test, loom)))]
#[derive(Default)]
pub(crate) struct Event(std::sync::OnceLock<()>);

#[cfg(not(all(test, loom)))]
impl Event {
    /// Wakes all who wait with one system call.
    pub fn set(&self) {
        let _ = self.0.set(());
    }

    pub fn wait(&self) {
        self.0.wait();
    }

    pub fn is_set(&self) -> bool {
        self.0.get().is_some()
    }
}

#[cfg(all(test, loom))]
#[derive(Default)]
pub(crate) struct Event(Mutex<bool>, Condvar);

#[cfg(all(test, loom))]
impl Event {
    pub fn set(&self) {
        *self.0.lock().unwrap() = true;
        self.1.notify_all();
    }

    pub fn wait(&self) {
        let mut happened = self.0.lock().unwrap();
        while !*happened {
            happened = self.1.wait(happened).unwrap();
        }
    }

    pub fn is_set(&self) -> bool {
        *self.0.lock().unwrap()
    }
}
