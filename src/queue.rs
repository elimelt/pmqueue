use std::fmt;
use std::fs::{File, OpenOptions};
use std::ops::{Deref, Range};
use std::path::Path;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, TryLockError};
use std::time::{Duration, Instant};

use crate::commit::{Call, Crews, Gate, Outcome, Output, Ticket, Work};
use crate::engine::{Batch, Config, Engine, Pos, Receipt, Stats};
use crate::env;
use crate::error::{Error, Result};
use crate::format::valid_segment_size;
use crate::message::{Message, NewMessage};
use crate::storage::Storage;
use crate::sync::{AtomicUsize, Condvar, Mutex, MutexGuard, Ordering, thread};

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
    /// Work of threads that found somebody else at the engine. Whoever lets go
    /// of the engine looks here afterwards, and whoever adds something tries the
    /// engine again afterwards, so nothing is forgotten here.
    line: Mutex<Vec<Arc<Ticket>>>,
    crews: Crews,
    io: Arc<S>,
    gate: Arc<Gate>,
    uuid: u64,
    shared: bool,
    busy_timeout: Duration,
    /// Goes up when consumers that found nothing should look again.
    news: Mutex<u32>,
    arrivals: Condvar,
    /// Threads waiting on `arrivals`. They add themselves before they look, and
    /// whoever has news checks after using the engine, so it sees every one that
    /// has missed them.
    waiting: AtomicUsize,
}

/// How often a thread does the work of others before it lets one of them do it.
const ROUNDS: u32 = 4;

/// Holds the file lock.
struct Locked<'a, S: Storage>(&'a S);

impl<'a, S: Storage> Locked<'a, S> {
    fn new(io: &'a S, timeout: Duration) -> Result<Self> {
        if io.try_lock()? {
            return Ok(Locked(io));
        }
        // Holders are done within microseconds unless they have to sync, and the
        // shortest sleep is much longer. There is no portable lock with a timeout.
        let start = Instant::now();
        let mut nap = Duration::from_micros(50);
        loop {
            if start.elapsed() < Duration::from_micros(50) {
                thread::yield_now();
            } else {
                #[cfg(not(all(test, loom)))]
                thread::sleep(nap);
                #[cfg(all(test, loom))]
                thread::yield_now();
                nap = (nap * 2).min(Duration::from_millis(1));
            }
            if io.try_lock()? {
                return Ok(Locked(io));
            }
            if start.elapsed() >= timeout {
                return Err(Error::Busy);
            }
        }
    }
}

impl<S: Storage> Drop for Locked<'_, S> {
    fn drop(&mut self) {
        // Closing the file unlocks it too, so there is nothing to handle.
        let _ = self.0.unlock();
    }
}

/// Tickets that are being served. If that ends in a panic, their threads must not
/// wait for ever, and neither must those who are still in line.
struct Serving<'a, S> {
    core: &'a Core<S>,
    group: Vec<Arc<Ticket>>,
    done: bool,
}

impl<S> Drop for Serving<'_, S> {
    fn drop(&mut self) {
        if !self.done {
            let mut line = self.core.line.lock().unwrap_or_else(|e| e.into_inner());
            for ticket in self.group.drain(..).chain(line.drain(..)) {
                ticket.done(Err(Error::Poisoned));
            }
        }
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
        Ok(Core {
            uuid: engine.uuid(),
            engine: Mutex::new(engine),
            line: Mutex::new(Vec::new()),
            crews: Crews::default(),
            io,
            gate,
            shared: !options.exclusive,
            busy_timeout: options.busy_timeout,
            news: Mutex::new(0),
            arrivals: Condvar::new(),
            waiting: AtomicUsize::new(0),
        })
    }

    /// The engine, if nobody else is using it.
    fn try_engine(&self) -> Result<Option<MutexGuard<'_, Engine<S>>>> {
        match self.engine.try_lock() {
            Ok(engine) => Ok(Some(engine)),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Poisoned(_)) => Err(Error::Poisoned),
        }
    }

    fn line(&self) -> MutexGuard<'_, Vec<Arc<Ticket>>> {
        // Nothing panics while holding this lock.
        self.line.lock().unwrap_or_else(|e| e.into_inner())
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
        let mut engine = self.engine.lock().map_err(|_| Error::Poisoned)?;
        let result = self.run(&mut engine, f);
        drop(engine);
        self.leave();
        result
    }

    /// Does the work of those who came while this thread had the engine.
    fn leave(&self) {
        if let Some(engine) = self.next_engine(0) {
            self.serve(engine);
        }
    }

    /// The engine, if somebody is in line and nobody else sees to it.
    fn next_engine(&self, rounds: u32) -> Option<MutexGuard<'_, Engine<S>>> {
        let line = self.line();
        let first = line.first()?;
        if rounds >= ROUNDS {
            first.call(Call::Serve);
            return None;
        }
        drop(line);
        self.try_engine().ok().flatten()
    }

    /// Does what is in line.
    fn serve(&self, engine: MutexGuard<'_, Engine<S>>) {
        let mut serving = Serving { core: self, group: Vec::new(), done: false };
        // From here on, so that it is let go before `serving`.
        let mut engine = engine;
        for rounds in 1.. {
            serving.group = std::mem::take(&mut *self.line());
            let mut works: Vec<_> =
                serving.group.iter().map(|t| t.start().expect("in line once")).collect();
            let results = self.do_all(&mut engine, &mut works, false);
            drop(engine);
            let news = results.iter().any(|r| matches!(r, Ok((_, Some(_)))));
            for (ticket, result) in serving.group.drain(..).zip(results) {
                ticket.done(result.map(|(output, _)| (output, Ok(()))));
            }
            if news {
                self.wake();
            }
            match self.next_engine(rounds) {
                Some(next) => engine = next,
                None => break,
            }
        }
        serving.done = true;
    }

    /// Does the work of several threads under one lock and with as few writes as
    /// possible.
    fn do_all(&self, engine: &mut Engine<S>, works: &mut [Work<'_>], sync: bool) -> Vec<Done> {
        let mut results: Vec<Done> = Vec::with_capacity(works.len());
        let ran = self.run(engine, |engine| {
            engine.hold(works.len() > 1)?;
            for work in &mut *works {
                if engine.is_suspect() {
                    break;
                }
                results.push(act(engine, work, sync));
            }
            let flushed = engine.hold(false);
            if flushed.is_err() || engine.is_suspect() {
                // What was only held is lost, whatever the engine said of it.
                let written = engine.written();
                for result in &mut results {
                    if matches!(result, Ok((_, Some(pos))) if *pos > written) {
                        *result = Err(flushed.as_ref().map_or_else(Error::again, |()| Error::Busy));
                    }
                }
                // The others one by one.
                for work in &mut works[results.len()..] {
                    results.push(engine.catch_up(false).and_then(|()| act(engine, work, sync)));
                }
            }
            Ok(())
        });
        if let Err(e) = ran {
            results.extend(works[results.len()..].iter().map(|_| Err(e.again())));
        }
        results
    }

    /// Does the work, which `sync_part` then syncs.
    fn do_part(&self, part: &mut Part, works: &mut [Work<'_>]) {
        let Ok(mut engine) = self.engine.lock() else {
            part.results.extend(works.iter().map(|_| Err(Error::Poisoned)));
            return;
        };
        let results = self.do_all(&mut engine, works, true);
        let rewinds = self.gate.rewinds();
        drop(engine);
        let last = results.iter().filter_map(|r| r.as_ref().ok()?.1).max();
        if let Some(last) = last {
            let (pos, before) = part.last.unwrap_or((last, rewinds));
            part.last = Some((pos.max(last), before));
            self.wake();
        }
        part.results.extend(results);
        self.leave();
    }

    fn sync_part(&self, part: Part) -> (Vec<Result<Outcome>>, Duration) {
        let start = Instant::now();
        let ok = part
            .last
            .is_none_or(|(pos, rewinds)| self.gate.sync_to(pos, rewinds, &*self.io).is_ok());
        let took = start.elapsed();
        let outcome = |(output, pos): (Output, Option<Pos>)| {
            (output, if ok || pos.is_none() { Ok(()) } else { Err(Error::SyncFailed) })
        };
        (part.results.into_iter().map(|r| r.map(outcome)).collect(), took)
    }

    /// Does the work, or has another thread do it. With `sync` it is on disk
    /// afterwards.
    fn submit(&self, mut work: Work<'_>, sync: bool) -> Result<Outcome> {
        if sync {
            return self.crews.submit(
                work,
                |part, works| self.do_part(part, works),
                |part| self.sync_part(part),
            );
        }
        let Some(mut engine) = self.try_engine()? else {
            return self.stand_in_line(work.into_owned());
        };
        let result = self.run(&mut engine, |e| act(e, &mut work, sync));
        drop(engine);
        if matches!(result, Ok((_, Some(_)))) {
            self.wake();
        }
        self.leave();
        result.map(|(output, _)| (output, Ok(())))
    }

    fn stand_in_line(&self, work: Work<'static>) -> Result<Outcome> {
        let ticket = Ticket::new(work);
        self.line().push(ticket.clone());
        let mut call = Call::Serve;
        while call != Call::Done {
            if let Some(engine) = self.try_engine()? {
                self.serve(engine);
            }
            call = ticket.wait();
        }
        ticket.result()
    }

    /// Makes waiting consumers look again. Without any, this saves the system
    /// call that a condition variable makes whether or not somebody waits.
    fn wake(&self) {
        if self.waiting.load(Ordering::Relaxed) > 0 {
            *self.news.lock().unwrap_or_else(|e| e.into_inner()) += 1;
            self.arrivals.notify_all();
        }
    }

    pub fn push(&self, m: NewMessage<'_>, level: Durability) -> Result<u64> {
        let batch = Batch::encode([(m.kind, 0, m.payload)].into_iter(), false)?;
        Ok(self.push_batch(batch, level)?.start)
    }

    pub fn push_batch(&self, batch: Batch, level: Durability) -> Result<Range<u64>> {
        let count = u64::from(batch.count());
        if count == 0 {
            let next = self.with(|e| Ok(e.next_id()))?;
            return Ok(next..next);
        }
        let (output, synced) = self.submit(Work::Push(batch), level == Durability::Full)?;
        let Output::Pushed(id) = output else { unreachable!("a push") };
        synced.map(|()| id..id + count)
    }

    pub fn take(
        &self,
        max: usize,
        lease_ms: Option<u64>,
        level: Durability,
        mut out: impl FnMut(Message),
    ) -> Result<()> {
        let work = Work::Take { max, lease_ms };
        let (output, synced) = self.submit(work, level == Durability::Full)?;
        match output {
            Output::One(message) => message.into_iter().for_each(&mut out),
            Output::Many(messages) => messages.into_iter().for_each(&mut out),
            _ => unreachable!("a take"),
        }
        synced
    }

    /// Like `take` for one message, but waits up to `timeout` for it.
    pub fn take_wait(
        &self,
        timeout: Duration,
        lease_ms: Option<u64>,
        level: Durability,
    ) -> Result<Option<Message>> {
        let first = self.take_one(lease_ms, level)?;
        if first.is_some() || timeout.is_zero() {
            return Ok(first);
        }
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let result = self.keep_looking(timeout, lease_ms, level);
        self.waiting.fetch_sub(1, Ordering::Relaxed);
        result
    }

    fn take_one(&self, lease_ms: Option<u64>, level: Durability) -> Result<Option<Message>> {
        let mut found = None;
        self.take(1, lease_ms, level, |m| found = Some(m))?;
        Ok(found)
    }

    fn keep_looking(
        &self,
        timeout: Duration,
        lease_ms: Option<u64>,
        level: Durability,
    ) -> Result<Option<Message>> {
        let news = || self.news.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = Instant::now().checked_add(timeout);
        let mut poll = Duration::from_micros(500);
        loop {
            let seen = *news();
            let found = self.take_one(lease_ms, level)?;
            if found.is_some() {
                return Ok(found);
            }
            let mut nap = Duration::from_secs(3600);
            if let Some(deadline) = deadline {
                nap = deadline.saturating_duration_since(Instant::now());
                if nap.is_zero() {
                    return Ok(None);
                }
            }
            let due = self.engine.lock().map_err(|_| Error::Poisoned)?.next_due();
            self.leave();
            if let Some(due) = due {
                let left = due.saturating_sub(env::now_ms()).max(1);
                nap = nap.min(Duration::from_millis(left));
            }
            if self.shared {
                // Another process can't wake us, so look again now and then.
                nap = nap.min(poll);
                poll = (poll * 2).min(Duration::from_millis(10));
            }
            let now = news();
            if *now == seen {
                drop(self.arrivals.wait_timeout(now, nap));
            }
        }
    }

    pub fn ack(&self, receipts: &[Receipt], level: Durability) -> Result<usize> {
        let work = Work::Ack(receipts.into());
        let (output, synced) = self.submit(work, level == Durability::Full)?;
        let Output::Acked(n) = output else { unreachable!("an ack") };
        synced.map(|()| n)
    }

    pub fn set_deadline(&self, receipt: &Receipt, after: Duration) -> Result<()> {
        self.with(|e| e.set_deadline(receipt, millis(after)))?;
        self.wake();
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        self.submit(Work::Nothing, true)?.1
    }
}

/// Work that is done and not synced yet.
#[derive(Default)]
struct Part {
    results: Vec<Done>,
    /// How far the log goes with it, and how many rewinds there had been.
    last: Option<(Pos, u32)>,
}

/// What came of some work, and how far the log goes with it if that has changed.
type Done = Result<(Output, Option<Pos>)>;

fn act<S: Storage>(engine: &mut Engine<S>, work: &mut Work<'_>, sync: bool) -> Done {
    match work {
        Work::Push(batch) => {
            let (id, pos) = engine.push(batch, sync)?;
            Ok((Output::Pushed(id), Some(pos)))
        }
        Work::Take { max: 1, lease_ms } => {
            let mut found = None;
            let pos = engine.take(1, *lease_ms, sync, |m| found = Some(m))?;
            Ok((Output::One(found), pos))
        }
        Work::Take { max, lease_ms } => {
            let mut found = Vec::new();
            let pos = engine.take(*max, *lease_ms, sync, |m| found.push(m))?;
            Ok((Output::Many(found), pos))
        }
        Work::Ack(receipts) => {
            let (n, pos) = engine.ack(receipts, sync)?;
            Ok((Output::Acked(n), pos))
        }
        // The engine is up to date, so this covers what other handles wrote.
        Work::Nothing => Ok((Output::Nothing, Some(engine.tail()))),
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
        deliveries.iter().for_each(|d| d.settled.store(true, Relaxed));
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
    settled: std::sync::atomic::AtomicBool,
}

impl Delivery {
    fn new(queue: &Queue, message: Message) -> Self {
        Delivery { queue: queue.clone(), message, settled: false.into() }
    }

    /// Removes the message from the queue.
    ///
    /// [`Error::LeaseLost`] means that the lease ran out and somebody else got
    /// the message; the work may be done twice. After other errors, such as
    /// [`Error::Busy`], this can be tried again.
    pub fn ack(&self) -> Result<()> {
        let acked = self.queue.ack_receipts(&[self.receipt()])?;
        self.settled.store(true, Relaxed);
        if acked == 0 { Err(Error::LeaseLost) } else { Ok(()) }
    }

    /// Gives the message back, to be delivered again after `delay`.
    pub fn release(&self, delay: Duration) -> Result<()> {
        self.queue.core.set_deadline(&self.receipt(), delay)?;
        self.settled.store(true, Relaxed);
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
        self.settled.store(true, Relaxed);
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
