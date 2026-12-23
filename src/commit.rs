//! How threads that use a queue at the same time help each other.
//!
//! Only one thread at a time can use the engine. The others stand in line, and
//! whoever has the engine does their work as well, under one lock on the file and
//! with one write. In the same way one thread syncs for all whose work is written
//! by then. A thread sleeps at most until its work is done, whoever did it.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::engine::{Batch, Pos, Receipt};
use crate::error::{Error, Result};
use crate::message::Message;
use crate::storage::Storage;
use crate::sync::{AtomicBool, AtomicU32, Mutex, MutexGuard, Ordering, Thread, thread};

/// A sync waits for more threads to join it for at most this fraction of the
/// time that the last one took.
const PATIENCE: u32 = 2;

/// Something to do with the engine.
pub(crate) enum Work<'a> {
    Push(Batch),
    Take { max: usize, lease_ms: Option<u64> },
    Ack(Cow<'a, [Receipt]>),
}

impl Work<'_> {
    pub fn into_owned(self) -> Work<'static> {
        match self {
            Work::Push(batch) => Work::Push(batch),
            Work::Take { max, lease_ms } => Work::Take { max, lease_ms },
            Work::Ack(receipts) => Work::Ack(Cow::Owned(receipts.into_owned())),
        }
    }
}

/// What came of it.
pub(crate) enum Output {
    /// The id of the first message.
    Pushed(u64),
    One(Option<Message>),
    Many(Vec<Message>),
    Acked(usize),
}

/// What a thread that waits is called for.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub(crate) enum Call {
    /// Its work is done.
    Done = 1,
    /// Work is in line, its own maybe, and nobody has the engine.
    Serve = 2,
    /// Its work is written, and nobody is syncing.
    Lead = 3,
}

enum Turn {
    InLine(Work<'static>, bool),
    Running,
    Written(Output),
    Done(Result<Outcome>),
}

/// The output, and how the sync went. After one that failed it is unknown whether
/// the work will survive a crash, but it is done.
pub(crate) type Outcome = (Output, Result<()>);

/// A thread's place in line. It gets the result there.
pub(crate) struct Ticket {
    thread: Thread,
    /// The last [`Call`], or 0.
    call: AtomicU32,
    turn: Mutex<Turn>,
}

impl Ticket {
    pub fn new(work: Work<'static>, sync: bool) -> Arc<Ticket> {
        Ticket::with(Turn::InLine(work, sync))
    }

    fn with(turn: Turn) -> Arc<Ticket> {
        let thread = thread::current();
        Arc::new(Ticket { thread, call: AtomicU32::new(0), turn: Mutex::new(turn) })
    }

    fn turn(&self) -> MutexGuard<'_, Turn> {
        self.turn.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Takes the work, and whether it has to be synced.
    pub fn start(&self) -> Option<(Work<'static>, bool)> {
        match std::mem::replace(&mut *self.turn(), Turn::Running) {
            Turn::InLine(work, sync) => Some((work, sync)),
            _ => None,
        }
    }

    fn written(&self, output: Output) {
        *self.turn() = Turn::Written(output);
    }

    pub fn done(&self, result: Result<Outcome>) {
        *self.turn() = Turn::Done(result);
        self.call(Call::Done);
    }

    fn synced(&self, ok: bool) {
        let mut turn = self.turn();
        if let Turn::Written(output) = std::mem::replace(&mut *turn, Turn::Running) {
            *turn = Turn::Done(Ok((output, if ok { Ok(()) } else { Err(Error::SyncFailed) })));
        }
        drop(turn);
        self.call(Call::Done);
    }

    pub fn call(&self, call: Call) {
        self.call.store(call as u32, Ordering::Release);
        self.thread.unpark();
    }

    /// Sleeps until there is a call.
    pub fn wait(&self) -> Call {
        // Going to sleep and waking up takes longer than most work.
        let mut spins = if cfg!(loom) { 0 } else { SPINS };
        loop {
            match self.call.swap(0, Ordering::Acquire) {
                1 => return Call::Done,
                2 => return Call::Serve,
                3 => return Call::Lead,
                _ if spins > 0 => {
                    spins -= 1;
                    std::hint::spin_loop();
                }
                _ => thread::park(),
            }
        }
    }

    /// The result, after the call for [`Call::Done`].
    pub fn result(&self) -> Result<Outcome> {
        match std::mem::replace(&mut *self.turn(), Turn::Running) {
            Turn::Done(result) => result,
            _ => Err(Error::Poisoned),
        }
    }
}

const SPINS: u32 = 100;

/// Tracks how much of the log is on disk and lets threads share syncs.
#[derive(Default)]
pub(crate) struct Gate {
    state: Mutex<GateState>,
    failed: AtomicBool,
    /// Counts what is written and has to be synced, wrapping around.
    arrived: AtomicU32,
    /// Held during a sync. The kernel reports a failed write to one sync only,
    /// so with two at once the wrong one might hear of it.
    one_sync: Mutex<()>,
}

#[derive(Default)]
struct GateState {
    durable: Pos,
    /// Goes up when the log turns out to be shorter than was thought.
    rewinds: u32,
    /// Somebody is syncing, or has been called to.
    syncing: bool,
    /// Threads whose work is written up to these positions.
    waiting: Vec<(Arc<Ticket>, Pos)>,
    /// Value of `arrived` that the next sync should wait for, for so long.
    expected: u32,
    patience: Duration,
    /// The thread that is doing so, asleep.
    sleeper: Option<Thread>,
}

/// What a thread has to do so that its own work is on disk.
pub(crate) enum Role {
    Nothing,
    /// Sync up to this position, and for others too.
    Lead(Pos),
    Wait(Arc<Ticket>),
}

impl Gate {
    fn lock(&self) -> MutexGuard<'_, GateState> {
        // Nothing panics while holding this lock.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn check(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) { Err(Error::SyncFailed) } else { Ok(()) }
    }

    pub fn durable(&self) -> Pos {
        self.lock().durable
    }

    pub fn raise(&self, pos: Pos) {
        let mut g = self.lock();
        g.durable = g.durable.max(pos);
    }

    /// Takes back what `raise` said about anything after `pos`.
    pub fn rewind(&self, pos: Pos) {
        let mut g = self.lock();
        if g.durable > pos {
            g.durable = pos;
            g.rewinds += 1;
        }
    }

    pub fn sync_now(&self, io: &impl Storage) -> Result<()> {
        let _one = self.one_sync.lock().unwrap_or_else(|e| e.into_inner());
        self.check()?;
        io.sync().map_err(|_| {
            self.failed.store(true, Ordering::Release);
            Error::SyncFailed
        })
    }

    /// Says that this thread has written up to `pos` and wants that on disk.
    pub fn begin(&self, pos: Pos) -> Role {
        let mut g = self.lock();
        if g.durable >= pos {
            return Role::Nothing;
        }
        self.count(&mut g, 1);
        if !g.syncing {
            g.syncing = true;
            return Role::Lead(pos);
        }
        let ticket = Ticket::with(Turn::Written(Output::Acked(0)));
        g.waiting.push((ticket.clone(), pos));
        Role::Wait(ticket)
    }

    /// Returns once that is so.
    pub fn finish(&self, role: Role, io: &impl Storage) -> Result<()> {
        match role {
            Role::Nothing => Ok(()),
            Role::Lead(pos) => self.lead(io, Some(pos)),
            Role::Wait(ticket) => {
                while ticket.wait() != Call::Done {
                    let _ = self.lead(io, None);
                }
                ticket.result()?.1
            }
        }
    }

    /// The same for work that was done for others. `own` is the ticket of this
    /// thread, if it has one; that should be called to sync first.
    pub fn enroll(&self, written: Vec<(Arc<Ticket>, Output, Pos)>, own: Option<&Arc<Ticket>>) {
        if written.is_empty() {
            return;
        }
        let mut g = self.lock();
        self.count(&mut g, written.len() as u32);
        for (ticket, output, pos) in written {
            ticket.written(output);
            g.waiting.push((ticket, pos));
        }
        if !g.syncing {
            g.syncing = true;
            let mine =
                g.waiting.iter().position(|(t, _)| own.is_some_and(|own| Arc::ptr_eq(t, own)));
            g.waiting[mine.unwrap_or(0)].0.call(Call::Lead);
        }
    }

    fn count(&self, g: &mut GateState, n: u32) {
        let arrived = self.arrived.fetch_add(n, Ordering::Relaxed).wrapping_add(n);
        if g.expected.wrapping_sub(arrived) as i32 <= 0
            && let Some(sleeper) = g.sleeper.take()
        {
            sleeper.unpark();
        }
    }

    /// Syncs for all who are waiting, and up to `own` for a thread that isn't
    /// among them. Then calls somebody to sync for those who have come since.
    pub fn lead(&self, io: &impl Storage, own: Option<Pos>) -> Result<()> {
        self.wait_for_others();
        let mut g = self.lock();
        let group = std::mem::take(&mut g.waiting);
        let rewinds = g.rewinds;
        drop(g);
        let size = group.len() as u32 + u32::from(own.is_some());
        let target = group.iter().map(|&(_, pos)| pos).chain(own).max().unwrap_or_default();
        let start = Instant::now();
        let result = self.sync_now(io);

        let mut g = self.lock();
        if result.is_ok() && g.rewinds == rewinds {
            g.durable = g.durable.max(target);
        }
        // A lone thread is its own next leader and needs no waiting for.
        let others = if size > 1 { size } else { 0 };
        g.expected = self.arrived.load(Ordering::Relaxed).wrapping_add(others);
        g.patience = (start.elapsed() / PATIENCE).min(Duration::from_millis(1));
        g.syncing = !g.waiting.is_empty();
        if let Some((next, _)) = g.waiting.first() {
            next.call(Call::Lead);
        }
        drop(g);
        for (ticket, _) in group {
            ticket.synced(result.is_ok());
        }
        result
    }

    /// The threads that the last sync served are likely to be back with their
    /// next commit in a moment. If this sync doesn't wait for them, the threads
    /// fall into two groups that take turns, and wait twice as long.
    fn wait_for_others(&self) {
        if cfg!(loom) {
            // Has no clock.
            return;
        }
        let g = self.lock();
        let (expected, patience) = (g.expected, g.patience);
        drop(g);
        let missing = || expected.wrapping_sub(self.arrived.load(Ordering::Relaxed)) as i32 > 0;
        let start = Instant::now();
        while missing() {
            let Some(left) = patience.checked_sub(start.elapsed()) else { break };
            if start.elapsed() < Duration::from_micros(30) {
                std::thread::yield_now();
                continue;
            }
            let mut g = self.lock();
            if missing() {
                g.sleeper = Some(thread::current());
                drop(g);
                #[cfg(not(loom))]
                thread::park_timeout(left);
                let _ = left;
            }
        }
        self.lock().sleeper = None;
    }
}
