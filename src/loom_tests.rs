//! Runs a few threads on one queue in every order that they can run in, with up
//! to a number of preemptions, and in every way that the memory model allows.
//!
//!     RUSTFLAGS="--cfg loom" cargo test --release --lib loom_tests
//!
//! A thread that waits for a call that never comes is a deadlock, which `loom`
//! reports. A sync takes time here: it saves what was written when it began, and
//! others can write until it is over.

use std::io;
use std::sync::Mutex;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use loom::sync::Arc;
use loom::sync::atomic::AtomicUsize;
use loom::thread;

use crate::commit::SLOW;
use crate::engine::Batch;
use crate::error::Error;
use crate::message::NewMessage;
use crate::queue::{Core, Durability, Options};
use crate::storage::Storage;

use Durability::{Full, Os};

struct Disk {
    current: Mutex<Vec<u8>>,
    durable: Mutex<Vec<u8>>,
    /// The lock on the file. Waiting for it can't be a loop here.
    locked: (loom::sync::Mutex<bool>, loom::sync::Condvar),
    /// How many syncs there were. Also a place where other threads can go first.
    syncs: AtomicUsize,
    /// The sync that fails, counted from 1.
    failing: usize,
}

type File = Arc<Disk>;

fn file(failing: usize) -> File {
    Arc::new(Disk {
        current: Mutex::default(),
        durable: Mutex::default(),
        locked: (loom::sync::Mutex::new(false), loom::sync::Condvar::new()),
        syncs: AtomicUsize::new(0),
        failing,
    })
}

impl Storage for File {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let data = self.current.lock().unwrap();
        let rest = data.get(offset as usize..).unwrap_or(&[]);
        let n = buf.len().min(rest.len());
        buf[..n].copy_from_slice(&rest[..n]);
        Ok(n)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        assert!(*self.locked.0.lock().unwrap(), "write without the file lock");
        let mut data = self.current.lock().unwrap();
        let end = offset as usize + buf.len();
        if data.len() < end {
            data.resize(end, 0);
        }
        data[offset as usize..end].copy_from_slice(buf);
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let written = self.current.lock().unwrap().clone();
        if self.syncs.fetch_add(1, SeqCst) + 1 == self.failing {
            return Err(io::Error::other("sync failed"));
        }
        *self.durable.lock().unwrap() = written;
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.current.lock().unwrap().len() as u64)
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        self.current.lock().unwrap().truncate(len as usize);
        Ok(())
    }

    fn try_lock(&self) -> io::Result<bool> {
        let mut locked = self.locked.0.lock().unwrap();
        while *locked {
            locked = self.locked.1.wait(locked).unwrap();
        }
        *locked = true;
        Ok(true)
    }

    fn unlock(&self) -> io::Result<()> {
        *self.locked.0.lock().unwrap() = false;
        self.locked.1.notify_one();
        Ok(())
    }
}

type Queue = Arc<Core<File>>;

fn open(file: &File, exclusive: bool) -> Queue {
    let options =
        Options::new().segment_size(4096).exclusive(exclusive).busy_timeout(Duration::MAX);
    Arc::new(Core::open(file.clone(), &options, || Ok(())).unwrap())
}

fn push(queue: &Queue, payload: u8, level: Durability) -> crate::Result<u64> {
    queue.push(NewMessage::new(&[payload]), level)
}

fn pop(queue: &Queue, level: Durability) -> Option<u8> {
    let mut found = None;
    queue.take(1, None, level, |m| found = Some(m[0])).unwrap();
    found
}

/// What a queue has after a loss of power that keeps no more than it must.
fn on_disk(file: &File) -> Vec<u8> {
    let left = file_with(file.durable.lock().unwrap().clone());
    contents(&open(&left, true))
}

fn file_with(content: Vec<u8>) -> File {
    let file = file(0);
    *file.current.lock().unwrap() = content;
    file
}

fn contents(queue: &Queue) -> Vec<u8> {
    let mut found = Vec::new();
    queue.with(|e| e.for_each(|m| found.push(m[0]))).unwrap();
    found
}

fn sorted(mut v: Vec<u8>) -> Vec<u8> {
    v.sort_unstable();
    v
}

/// Goes through all orders, once as if syncs were slow and once as if not.
fn check(preemptions: usize, f: impl Fn() + Sync + Send + 'static) {
    let f = std::sync::Arc::new(f);
    for slow in [false, true] {
        SLOW.set(slow);
        let f = f.clone();
        check_orders(preemptions, move || f());
    }
}

fn check_orders(preemptions: usize, f: impl Fn() + Sync + Send + 'static) {
    let more = std::env::var("MORE_PREEMPTIONS").map_or(0, |n| n.parse().unwrap());
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(preemptions + more);
    model.max_branches = 20_000;
    let runs = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = runs.clone();
    model.check(move || {
        count.fetch_add(1, SeqCst);
        f();
    });
    println!("{} orders", runs.load(SeqCst));
}

/// Runs one thread for each function.
fn at_once(threads: Vec<Box<dyn FnOnce() + Send>>) {
    let threads: Vec<_> = threads.into_iter().map(thread::spawn).collect();
    threads.into_iter().for_each(|t| t.join().unwrap());
}

/// Pushes one message and checks that it is on disk when that returns.
fn synced_push(file: &File, queue: &Queue, payload: u8) -> Box<dyn FnOnce() + Send> {
    let (file, queue) = (file.clone(), queue.clone());
    Box::new(move || {
        push(&queue, payload, Full).unwrap();
        assert!(on_disk(&file).contains(&payload), "{payload} is not on disk");
    })
}

#[test]
fn two_threads_that_sync() {
    check(3, || {
        let file = file(0);
        let queue = open(&file, true);
        at_once((1..=2).map(|n| synced_push(&file, &queue, n)).collect());
        assert_eq!(sorted(contents(&queue)), [1, 2]);
    });
}

#[test]
fn three_threads_that_sync() {
    check(2, || {
        let file = file(0);
        let queue = open(&file, true);
        at_once((1..=3).map(|n| synced_push(&file, &queue, n)).collect());
        assert_eq!(sorted(contents(&queue)), [1, 2, 3]);
    });
}

#[test]
fn three_threads_that_do_not_sync() {
    check(2, || {
        let file = file(0);
        let queue = open(&file, true);
        let run = |n| -> Box<dyn FnOnce() + Send> {
            let queue = queue.clone();
            Box::new(move || assert!(push(&queue, n, Os).is_ok()))
        };
        at_once((1..=3).map(run).collect());
        assert_eq!(sorted(contents(&queue)), [1, 2, 3]);
        assert_eq!(
            sorted(contents(&open(&file_with(file.current.lock().unwrap().clone()), true))),
            [1, 2, 3]
        );
    });
}

/// A thread that syncs, one that doesn't, and one that takes messages.
#[test]
fn different_kinds_of_work() {
    check(2, || {
        let file = file(0);
        let queue = open(&file, true);
        push(&queue, 1, Os).unwrap();
        let (a, b) = (queue.clone(), queue.clone());
        let popped = Arc::new(AtomicUsize::new(0));
        let got = popped.clone();
        at_once(vec![
            synced_push(&file, &queue, 2),
            Box::new(move || assert!(push(&a, 3, Os).is_ok())),
            Box::new(move || got.store(pop(&b, Os).unwrap().into(), SeqCst)),
        ]);
        assert_eq!(popped.load(SeqCst), 1, "first in, first out");
        assert_eq!(sorted(contents(&queue)), [2, 3]);
    });
}

/// Two consumers and one message. One of them gets it, and it is gone for good.
#[test]
fn a_message_goes_to_one_consumer() {
    check(3, || {
        let file = file(0);
        let queue = open(&file, true);
        push(&queue, 1, Full).unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let run = |_| -> Box<dyn FnOnce() + Send> {
            let (file, queue, count) = (file.clone(), queue.clone(), count.clone());
            Box::new(move || {
                if pop(&queue, Full).is_some() {
                    assert!(on_disk(&file).is_empty());
                    count.fetch_add(1, SeqCst);
                }
            })
        };
        at_once((0..2).map(run).collect());
        assert_eq!(count.load(SeqCst), 1);
    });
}

/// Here a consumer waits for ever if it is not woken, as nothing times out.
#[test]
fn a_waiting_consumer_is_woken() {
    for level in [Os, Full] {
        check(3, move || {
            let queue = open(&file(0), true);
            let other = queue.clone();
            let consumer = thread::spawn(move || {
                let message = other.take_wait(Duration::MAX, None, Os).unwrap().unwrap();
                assert_eq!(message[0], 1);
            });
            push(&queue, 1, level).unwrap();
            consumer.join().unwrap();
        });
    }
}

#[test]
fn two_waiting_consumers_are_woken() {
    check(2, || {
        let queue = open(&file(0), true);
        let run = |_| -> Box<dyn FnOnce() + Send> {
            let queue = queue.clone();
            Box::new(move || assert!(queue.take_wait(Duration::MAX, None, Os).unwrap().is_some()))
        };
        let mut threads: Vec<Box<dyn FnOnce() + Send>> = (0..2).map(run).collect();
        let queue = queue.clone();
        threads.push(Box::new(move || {
            let two = [(0, 0, &[1][..]), (0, 0, &[2][..])].into_iter();
            queue.push_batch(Batch::encode(two, false).unwrap(), Os).unwrap();
        }));
        at_once(threads);
    });
}

/// One sync fails. Everybody who needed it is told, and everybody after that.
#[test]
fn a_failed_sync_is_told_to_all_whom_it_concerns() {
    for threads in [2, 3] {
        check(4 - threads, move || {
            // Creating the file and opening it take one sync each.
            let file = file(3);
            let queue = open(&file, true);
            let run = |n| -> Box<dyn FnOnce() + Send> {
                let (file, queue) = (file.clone(), queue.clone());
                Box::new(move || match push(&queue, n, Full) {
                    Ok(_) => assert!(on_disk(&file).contains(&n)),
                    Err(e) => assert!(matches!(e, Error::SyncFailed)),
                })
            };
            at_once((1..=threads as u8).map(run).collect());
            assert!(matches!(push(&queue, 9, Os), Err(Error::SyncFailed)));
        });
    }
}

/// Two handles, as in two processes, that lock the file for each operation.
#[test]
fn two_handles_on_one_file() {
    check(2, || {
        let file = file(0);
        let queues = [open(&file, false), open(&file, false)];
        at_once((0..2).map(|n| synced_push(&file, &queues[n], n as u8 + 1)).collect());
        assert_eq!(contents(&queues[0]), contents(&queues[1]));
        assert_eq!(sorted(contents(&queues[0])), [1, 2]);
    });
}
