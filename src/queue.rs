use std::fmt;
use std::fs::{File, OpenOptions};
use std::ops::{Deref, Range};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::engine::{Batch, Config, Engine, Gate, Pos, Receipt, Stats};
use crate::env;
use crate::error::{Error, Result};
use crate::format::valid_segment_size;
use crate::message::{Message, NewMessage};
use crate::storage::Storage;

/// What a successful call promises about a crash.
///
/// Both levels keep the queue consistent through anything: after a crash it
/// opens with a prefix of what was done, in order, never with garbage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Durability {
    /// The change is on disk before the call returns, and survives power loss.
    /// Threads that commit at the same time share one sync.
    #[default]
    Full,
    /// The change is handed to the operating system before the call returns. It
    /// survives the process crashing or being killed. Power loss or a kernel
    /// crash can undo the most recent changes; [`Queue::sync`] limits which.
    Os,
}

/// Settings for opening a queue.
///
/// ```
/// # let dir = tempfile::tempdir()?;
/// # let path = dir.path().join("jobs.pmq");
/// use pmqueue::{Durability, Options};
///
/// let queue = Options::new()
///     .ack_durability(Durability::Os)
///     .max_size(1 << 30)
///     .open(path)?;
/// # Ok::<(), pmqueue::Error>(())
/// ```
#[derive(Debug, Clone)]
pub struct Options {
    durability: Durability,
    ack_durability: Durability,
    exclusive: bool,
    max_size: Option<u64>,
    segment_size: u32,
    busy_timeout: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            durability: Durability::Full,
            ack_durability: Durability::Full,
            exclusive: false,
            max_size: None,
            segment_size: 1 << 20,
            busy_timeout: Duration::from_secs(5),
        }
    }
}

impl Options {
    /// The defaults: everything synced, shared between processes, no size limit.
    pub fn new() -> Self {
        Self::default()
    }

    /// Durability of pushes. Default [`Durability::Full`].
    pub fn durability(mut self, level: Durability) -> Self {
        self.durability = level;
        self
    }

    /// Durability of [`pop`](Queue::pop) and of acknowledgements. Default
    /// [`Durability::Full`].
    ///
    /// With [`Durability::Os`], power loss can bring back messages that were
    /// already dealt with, but never loses one. Consumers that can take a
    /// repeat, which at-least-once delivery asks of them anyway, get a lot of
    /// speed for this.
    pub fn ack_durability(mut self, level: Durability) -> Self {
        self.ack_durability = level;
        self
    }

    /// Keeps the file locked for as long as the queue is open. Default `false`.
    ///
    /// Saves a few system calls per operation. Other handles, in this process
    /// or another, get [`Error::Busy`]. Opening this way also ends all leases,
    /// because whoever held them can't acknowledge any more; so a program that
    /// crashed and starts again gets its messages back at once.
    pub fn exclusive(mut self, yes: bool) -> Self {
        self.exclusive = yes;
        self
    }

    /// Makes pushes fail with [`Error::Full`] rather than grow the file past
    /// this many bytes. Space comes back one segment at a time, and
    /// acknowledgements may go over by a segment so that a full queue can
    /// always be drained. Default: no limit.
    ///
    /// Set this if the queue could fill the disk. Taking messages needs a
    /// little space too, so with a full disk it may not be possible to take
    /// them one at a time; large batches need far less.
    pub fn max_size(mut self, bytes: u64) -> Self {
        self.max_size = Some(bytes);
        self
    }

    /// The unit in which the file grows and is reused, fixed when the file is
    /// created: a multiple of 4096 up to 1 GiB. Default 1 MiB.
    pub fn segment_size(mut self, bytes: u32) -> Self {
        self.segment_size = bytes;
        self
    }

    /// How long to wait for another handle to let go of the file before giving
    /// up with [`Error::Busy`]. Default 5 seconds.
    pub fn busy_timeout(mut self, timeout: Duration) -> Self {
        self.busy_timeout = timeout;
        self
    }

    /// Opens the queue at `path`, creating it if there is no such file.
    pub fn open(&self, path: impl AsRef<Path>) -> Result<Queue> {
        let path = path.as_ref();
        let file =
            OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
        let core = Core::open(file, self, || {
            let dir = path.parent().filter(|p| !p.as_os_str().is_empty());
            File::open(dir.unwrap_or(Path::new(".")))?.sync_all()
        })?;
        Ok(Queue {
            core: Arc::new(core),
            durability: self.durability,
            ack_durability: self.ack_durability,
        })
    }
}

/// The queue over any storage; [`Queue`] is this over a file.
pub(crate) struct Core<S> {
    engine: Mutex<Engine<S>>,
    io: Arc<S>,
    gate: Arc<Gate>,
    uuid: u64,
    shared: bool,
    busy_timeout: Duration,
    arrivals: Condvar,
    /// Threads waiting on `arrivals`. Changed only with the engine locked, so
    /// whoever has just had that lock sees every waiter it has to wake.
    waiting: AtomicUsize,
}

/// Holds the file lock.
struct Locked<'a, S: Storage>(&'a S);

impl<'a, S: Storage> Locked<'a, S> {
    fn new(io: &'a S, timeout: Duration) -> Result<Self> {
        if io.try_lock()? {
            return Ok(Locked(io));
        }
        // Holders are done within microseconds unless they have to sync, so
        // start with short waits. There is no portable lock with a timeout.
        let start = Instant::now();
        let mut nap = Duration::from_micros(5);
        loop {
            std::thread::sleep(nap);
            if io.try_lock()? {
                return Ok(Locked(io));
            }
            if start.elapsed() >= timeout {
                return Err(Error::Busy);
            }
            nap = (nap * 2).min(Duration::from_millis(1));
        }
    }
}

impl<S: Storage> Drop for Locked<'_, S> {
    fn drop(&mut self) {
        // Closing the file unlocks it too, so there is nothing to handle.
        let _ = self.0.unlock();
    }
}

impl<S: Storage> Core<S> {
    /// `sync_name` makes the file's directory entry durable.
    pub fn open(
        io: S,
        options: &Options,
        sync_name: impl FnOnce() -> std::io::Result<()>,
    ) -> Result<Self> {
        if !valid_segment_size(options.segment_size) {
            return Err(Error::InvalidOption("segment_size"));
        }
        let io = Arc::new(io);
        let gate = Arc::new(Gate::default());
        let config = Config { segment_size: options.segment_size, max_size: options.max_size };
        let lock = Locked::new(&*io, options.busy_timeout)?;
        let (mut engine, created) = Engine::open(io.clone(), gate.clone(), &config)?;
        // Before anybody else can use the file. If we didn't create it, whoever
        // did may have died before getting here, so try, but don't insist.
        let named = sync_name();
        if created {
            named?;
        }
        if options.exclusive {
            std::mem::forget(lock);
            engine.end_all_leases()?;
        } else {
            drop(lock);
        }
        let core = Core {
            uuid: engine.uuid(),
            engine: Mutex::new(engine),
            io,
            gate,
            shared: !options.exclusive,
            busy_timeout: options.busy_timeout,
            arrivals: Condvar::new(),
            waiting: AtomicUsize::new(0),
        };
        Ok(core)
    }

    fn lock(&self) -> Result<MutexGuard<'_, Engine<S>>> {
        self.engine.lock().map_err(|_| Error::Poisoned)
    }

    /// Runs `f` on state that is up to date and that nobody else can change.
    fn run<R>(
        &self,
        engine: &mut Engine<S>,
        f: impl FnOnce(&mut Engine<S>) -> Result<R>,
    ) -> Result<R> {
        self.gate.check()?;
        let _lock =
            if self.shared { Some(Locked::new(&*self.io, self.busy_timeout)?) } else { None };
        engine.catch_up(self.shared)?;
        f(engine)
    }

    pub fn with<R>(&self, f: impl FnOnce(&mut Engine<S>) -> Result<R>) -> Result<R> {
        self.run(&mut *self.lock()?, f)
    }

    /// Makes waiting consumers look again. Without any, this saves the system
    /// call that a condition variable makes whether or not somebody waits.
    fn wake(&self) {
        if self.waiting.load(Ordering::Relaxed) > 0 {
            self.arrivals.notify_all();
        }
    }

    fn settle(&self, pos: Pos, level: Durability) -> Result<()> {
        match level {
            Durability::Os => Ok(()),
            Durability::Full => self.gate.sync_to(pos, &*self.io, || Ok(self.lock()?.tail())),
        }
    }

    pub fn push(&self, m: NewMessage<'_>, level: Durability) -> Result<u64> {
        let (id, pos) = self.with(|e| e.push(m.kind, m.payload, level == Durability::Full))?;
        self.wake();
        self.settle(pos, level)?;
        Ok(id)
    }

    pub fn push_batch(&self, batch: Batch, level: Durability) -> Result<Range<u64>> {
        let count = u64::from(batch.count());
        if count == 0 {
            let next = self.with(|e| Ok(e.next_id()))?;
            return Ok(next..next);
        }
        let (id, pos) = self.with(|e| e.push_batch(batch, level == Durability::Full))?;
        self.wake();
        self.settle(pos, level)?;
        Ok(id..id + count)
    }

    pub fn take(
        &self,
        max: usize,
        lease_ms: Option<u64>,
        level: Durability,
        out: impl FnMut(Message),
    ) -> Result<()> {
        let Some(pos) = self.with(|e| e.take(max, lease_ms, level == Durability::Full, out))?
        else {
            return Ok(());
        };
        if lease_ms.is_some() {
            // Waiters have to know when the new leases run out.
            self.wake();
        }
        self.settle(pos, level)
    }

    /// Like `take` for one message, but waits up to `timeout` for it.
    pub fn take_wait(
        &self,
        timeout: Duration,
        lease_ms: Option<u64>,
        level: Durability,
    ) -> Result<Option<Message>> {
        let deadline = Instant::now().checked_add(timeout);
        let mut poll = Duration::from_micros(500);
        let mut engine = self.lock()?;
        loop {
            let mut found = None;
            let fill = level == Durability::Full;
            let pos = self.run(&mut engine, |e| e.take(1, lease_ms, fill, |m| found = Some(m)))?;
            if let Some(pos) = pos {
                drop(engine);
                if lease_ms.is_some() {
                    self.wake();
                }
                self.settle(pos, level)?;
                return Ok(found);
            }
            let mut nap = Duration::from_secs(3600);
            if let Some(deadline) = deadline {
                nap = deadline.saturating_duration_since(Instant::now());
                if nap.is_zero() {
                    return Ok(None);
                }
            }
            if let Some(due) = engine.next_due() {
                let left = due.saturating_sub(env::now_ms()).max(1);
                nap = nap.min(Duration::from_millis(left));
            }
            if self.shared {
                // Another process can't wake us, so look again now and then.
                nap = nap.min(poll);
                poll = (poll * 2).min(Duration::from_millis(10));
            }
            self.waiting.fetch_add(1, Ordering::Relaxed);
            let woken = self.arrivals.wait_timeout(engine, nap);
            self.waiting.fetch_sub(1, Ordering::Relaxed);
            engine = woken.map_err(|_| Error::Poisoned)?.0;
        }
    }

    pub fn ack(&self, receipts: &[Receipt], level: Durability) -> Result<usize> {
        let (n, pos) = self.with(|e| e.ack(receipts, level == Durability::Full))?;
        if let Some(pos) = pos {
            self.settle(pos, level)?;
        }
        Ok(n)
    }

    pub fn set_deadline(&self, receipt: &Receipt, after: Duration) -> Result<()> {
        self.with(|e| e.set_deadline(receipt, millis(after)))?;
        self.wake();
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        // Through `with`, so that it covers what other handles wrote as well.
        let pos = self.with(|e| Ok(e.tail()))?;
        self.settle(pos, Durability::Full)
    }
}

fn millis(d: Duration) -> u64 {
    // Round up, so that a short lease is not an expired one.
    u64::try_from(d.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}

/// A durable first-in, first-out queue in a single file.
///
/// Cloning is cheap and gives another reference to the same open queue. All
/// methods take `&self` and can be called from any thread. Other processes can
/// open the same file at the same time unless [`Options::exclusive`] is set.
///
/// Don't carry a queue across `fork`; open it again in the child.
#[derive(Clone)]
pub struct Queue {
    core: Arc<Core<File>>,
    durability: Durability,
    ack_durability: Durability,
}

impl Queue {
    /// Opens the queue at `path` with the default [`Options`], creating it if
    /// there is no such file.
    pub fn open(path: impl AsRef<Path>) -> Result<Queue> {
        Options::new().open(path)
    }

    /// The same open queue with other durability levels for pushes and for
    /// acknowledgements. Handles with different levels can be mixed freely.
    pub fn with_durability(&self, push: Durability, ack: Durability) -> Queue {
        Queue { core: self.core.clone(), durability: push, ack_durability: ack }
    }

    /// Adds a message at the end and returns its id.
    pub fn push<'a>(&self, message: impl Into<NewMessage<'a>>) -> Result<u64> {
        self.core.push(message.into(), self.durability)
    }

    /// Adds messages that become visible, and durable, all together or not at
    /// all. Returns their ids. Far faster than pushing one at a time.
    pub fn push_batch<'a, I>(&self, messages: I) -> Result<Range<u64>>
    where
        I: IntoIterator,
        I::Item: Into<NewMessage<'a>>,
    {
        let messages = messages.into_iter().map(|m| {
            let m = m.into();
            (m.kind, 0, m.payload)
        });
        self.core.push_batch(Batch::encode(messages, false)?, self.durability)
    }

    pub(crate) fn push_encoded(&self, batch: Batch) -> Result<Range<u64>> {
        self.core.push_batch(batch, self.durability)
    }

    /// Takes the message at the front, for good.
    ///
    /// If the process crashes before it has dealt with the message, or if this
    /// returns [`Error::SyncFailed`], the message is lost. Use
    /// [`claim`](Queue::claim) where that matters.
    pub fn pop(&self) -> Result<Option<Message>> {
        let mut found = None;
        self.core.take(1, None, self.ack_durability, |m| found = Some(m))?;
        Ok(found)
    }

    /// Takes up to `max` messages in one commit. Returns what is there without
    /// waiting for more.
    pub fn pop_batch(&self, max: usize) -> Result<Vec<Message>> {
        let mut found = Vec::new();
        self.core.take(max, None, self.ack_durability, |m| found.push(m))?;
        Ok(found)
    }

    /// Like [`pop`](Queue::pop), but waits up to `timeout` for a message.
    ///
    /// A push through this handle or a clone wakes the caller at once. Pushes
    /// by other processes are noticed within about 10 ms.
    pub fn pop_timeout(&self, timeout: Duration) -> Result<Option<Message>> {
        self.core.take_wait(timeout, None, self.ack_durability)
    }

    /// Borrows the message at the front for up to `lease`.
    ///
    /// Until then nobody else gets it. [`Delivery::ack`] removes it. If that
    /// doesn't happen, because the consumer gave up, crashed or took too long,
    /// the message is delivered again, ahead of newer ones. So every message is
    /// dealt with at least once, and sometimes twice.
    pub fn claim(&self, lease: Duration) -> Result<Option<Delivery>> {
        Ok(self.claim_batch(1, lease)?.pop())
    }

    /// Borrows up to `max` messages in one commit. Returns what is there
    /// without waiting for more.
    pub fn claim_batch(&self, max: usize, lease: Duration) -> Result<Vec<Delivery>> {
        let mut found = Vec::new();
        // Losing a claim in a crash only means that the message is delivered
        // again, which is what has to happen then. So it needs no sync.
        self.core.take(max, Some(millis(lease)), Durability::Os, |m| {
            found.push(Delivery::new(self, m));
        })?;
        Ok(found)
    }

    /// Like [`claim`](Queue::claim), but waits up to `timeout` for a message.
    pub fn claim_timeout(&self, lease: Duration, timeout: Duration) -> Result<Option<Delivery>> {
        let found = self.core.take_wait(timeout, Some(millis(lease)), Durability::Os)?;
        Ok(found.map(|m| Delivery::new(self, m)))
    }

    /// Acknowledges many deliveries in one commit. Returns how many still held
    /// their lease; the others have been or will be delivered again.
    pub fn ack_batch(&self, deliveries: &[Delivery]) -> Result<usize> {
        let receipts: Vec<Receipt> = deliveries.iter().map(Delivery::receipt).collect();
        let acked = self.ack_receipts(&receipts)?;
        deliveries.iter().for_each(|d| d.settled.store(true, Ordering::Relaxed));
        Ok(acked)
    }

    /// Acknowledges by receipt, for consumers that can't keep the [`Delivery`].
    /// Returns how many still held their lease.
    pub fn ack_receipts(&self, receipts: &[Receipt]) -> Result<usize> {
        self.core.ack(receipts, self.ack_durability)
    }

    /// Number of messages that are not acknowledged yet, leased ones included.
    pub fn len(&self) -> Result<u64> {
        self.core.with(|e| Ok(e.len()))
    }

    /// Whether [`len`](Queue::len) is 0.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Counts and sizes.
    pub fn stats(&self) -> Result<Stats> {
        self.core.with(|e| e.stats())
    }

    /// Makes everything done so far survive power loss, whichever handle or
    /// process did it.
    pub fn sync(&self) -> Result<()> {
        self.core.sync()
    }

    /// Reads every message in the queue and checks it against its checksum.
    /// Returns how many there are, or [`Error::Corrupt`].
    pub fn verify(&self) -> Result<u64> {
        let mut n = 0;
        self.core.with(|e| e.for_each(|_| n += 1))?;
        Ok(n)
    }

    /// Drops messages at the front that can't be read because the file was
    /// damaged, up to the first good one, and returns how many that were.
    ///
    /// Without this, a queue with a damaged message at the front would report
    /// [`Error::Corrupt`] for ever. It is never done on its own, because it
    /// throws messages away. 0 means that no message was lost: either nothing
    /// was damaged, or only bookkeeping was, and the queue is past it now.
    pub fn skip_damaged(&self) -> Result<u64> {
        self.core.with(|e| e.skip_damaged())
    }

    /// Returns free space at the end of the file to the file system.
    ///
    /// Not needed for normal use: space is reused without it. It helps after a
    /// backlog that is unlikely to come back.
    pub fn shrink(&self) -> Result<()> {
        self.core.with(|e| e.shrink())
    }
}

impl fmt::Debug for Queue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Queue")
            .field("durability", &self.durability)
            .field("ack_durability", &self.ack_durability)
            .field("exclusive", &!self.core.shared)
            .finish_non_exhaustive()
    }
}

/// A message on loan from [`Queue::claim`]. Dereferences to the [`Message`].
///
/// Dropping it before [`ack`](Delivery::ack) has succeeded makes the message
/// available again straight away, so an early return or a panic in a consumer
/// does not lose it.
pub struct Delivery {
    queue: Queue,
    message: Message,
    /// Whether the message is dealt with, one way or the other.
    settled: AtomicBool,
}

impl Delivery {
    fn new(queue: &Queue, message: Message) -> Self {
        Delivery { queue: queue.clone(), message, settled: AtomicBool::new(false) }
    }

    /// Removes the message from the queue.
    ///
    /// [`Error::LeaseLost`] means that the lease ran out and somebody else got
    /// the message; the work may be done twice. After other errors, such as
    /// [`Error::Busy`], this can be tried again.
    pub fn ack(&self) -> Result<()> {
        let acked = self.queue.ack_receipts(&[self.receipt()])?;
        self.settled.store(true, Ordering::Relaxed);
        if acked == 0 { Err(Error::LeaseLost) } else { Ok(()) }
    }

    /// Gives the message back, to be delivered again after `delay`.
    pub fn release(&self, delay: Duration) -> Result<()> {
        self.queue.core.set_deadline(&self.receipt(), delay)?;
        self.settled.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Makes the lease end `lease` from now.
    pub fn extend(&self, lease: Duration) -> Result<()> {
        self.queue.core.set_deadline(&self.receipt(), lease)
    }

    /// Identifies this delivery, for [`Queue::ack_receipts`].
    pub fn receipt(&self) -> Receipt {
        Receipt { queue: self.queue.core.uuid, id: self.id(), attempt: self.attempts() }
    }

    /// Splits off the message. It is no longer given back on drop, only when
    /// the lease runs out.
    pub fn into_parts(self) -> (Message, Receipt) {
        self.settled.store(true, Ordering::Relaxed);
        (self.message.clone(), self.receipt())
    }
}

impl Deref for Delivery {
    type Target = Message;
    fn deref(&self) -> &Message {
        &self.message
    }
}

impl fmt::Debug for Delivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Delivery").field(&self.message).finish()
    }
}

impl Drop for Delivery {
    fn drop(&mut self) {
        if !*self.settled.get_mut() {
            // If this fails the lease still runs out in time.
            let _ = self.queue.core.set_deadline(&self.receipt(), Duration::ZERO);
        }
    }
}
