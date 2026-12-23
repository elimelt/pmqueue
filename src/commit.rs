//! How threads that use a queue at the same time help each other.
//!
//! Only one thread at a time can use the engine. For work that isn't synced, the
//! others stand in line, and whoever has the engine does their work as well,
//! under one lock on the file and with one write.
//!
//! Work that has to be synced takes much longer. All who come during one sync form
//! a crew. The first of them does the work of all as soon as that sync is over,
//! and then syncs once for all.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::engine::{Batch, Pos, Receipt};
use crate::error::{Error, Result};
use crate::message::Message;
use crate::storage::Storage;
use crate::sync::{AtomicBool, AtomicU32, Event, Mutex, MutexGuard, Ordering, Thread, thread};

/// Something to do with the engine.
pub(crate) enum Work<'a> {
    Push(Batch),
    Take {
        max: usize,
        lease_ms: Option<u64>,
    },
    Ack(Cow<'a, [Receipt]>),
    /// Only wants all that is written to be synced.
    Nothing,
}

impl Work<'_> {
    pub fn into_owned(self) -> Work<'static> {
        match self {
            Work::Push(batch) => Work::Push(batch),
            Work::Take { max, lease_ms } => Work::Take { max, lease_ms },
            Work::Ack(receipts) => Work::Ack(Cow::Owned(receipts.into_owned())),
            Work::Nothing => Work::Nothing,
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
    Nothing,
}

/// The output, and how the sync went. After one that failed it is unknown whether
/// the work will survive a crash, but it is done.
pub(crate) type Outcome = (Output, Result<()>);

// ---- work that isn't synced ----

/// What a thread in line is called for.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub(crate) enum Call {
    /// Its work is done.
    Done = 1,
    /// Work is in line, its own maybe, and nobody has the engine.
    Serve = 2,
}

enum Turn {
    InLine(Work<'static>),
    Running,
    Done(Result<Outcome>),
}

/// A thread's place in line. It gets the result there.
pub(crate) struct Ticket {
    thread: Thread,
    /// The last [`Call`], or 0.
    call: AtomicU32,
    turn: Mutex<Turn>,
}

/// Going to sleep and being woken takes longer than most work. So a thread in line
/// first looks this many times whether it is done, for 10 to 100 microseconds.
const SPINS: u32 = if cfg!(all(test, loom)) { 0 } else { 2000 };

impl Ticket {
    pub fn new(work: Work<'static>) -> Arc<Ticket> {
        let (thread, turn) = (thread::current(), Mutex::new(Turn::InLine(work)));
        Arc::new(Ticket { thread, call: AtomicU32::new(0), turn })
    }

    fn turn(&self) -> MutexGuard<'_, Turn> {
        self.turn.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Takes the work.
    pub fn start(&self) -> Option<Work<'static>> {
        match std::mem::replace(&mut *self.turn(), Turn::Running) {
            Turn::InLine(work) => Some(work),
            _ => None,
        }
    }

    pub fn done(&self, result: Result<Outcome>) {
        *self.turn() = Turn::Done(result);
        self.call(Call::Done);
    }

    pub fn call(&self, call: Call) {
        // A plain store would do, but `loom` lets it get lost to the swap in `wait`.
        self.call.swap(call as u32, Ordering::AcqRel);
        self.thread.unpark();
    }

    /// Waits until there is a call.
    pub fn wait(&self) -> Call {
        let mut spins = SPINS;
        loop {
            match self.call.swap(0, Ordering::Acquire) {
                1 => return Call::Done,
                2 => return Call::Serve,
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

// ---- work that is synced ----

/// A crew waits for more threads to join it for at most this fraction of the time
/// that the last sync took.
const PATIENCE: u32 = 2;
/// Syncs that are faster than this are over before the threads have been woken and
/// are back, so waiting for them costs more than another sync.
const FAST: Duration = Duration::from_micros(250);

/// Threads that share a sync.
struct Crew {
    /// The one that does the work.
    leader: Thread,
    jobs: Mutex<Vec<Job>>,
    /// Set when all is done and synced.
    over: Arc<Event>,
}

enum Job {
    Todo(Work<'static>),
    Done(Result<Outcome>),
}

impl Crew {
    fn jobs(&self) -> MutexGuard<'_, Vec<Job>> {
        // Nothing panics while holding this lock.
        self.jobs.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn result(&self, n: usize) -> Result<Outcome> {
        // Without a result, the leader has panicked.
        match self.jobs().get_mut(n) {
            Some(job) => match std::mem::replace(job, Job::Done(Err(Error::Poisoned))) {
                Job::Done(result) => result,
                Job::Todo(_) => Err(Error::Poisoned),
            },
            None => Err(Error::Poisoned),
        }
    }
}

/// Lets one thread at a time work and sync, for all who came before it began.
#[derive(Default)]
pub(crate) struct Crews {
    state: Mutex<CrewsState>,
}

#[derive(Default)]
struct CrewsState {
    /// Set when the crew, or the single thread, that is at work will be done.
    /// `None` if there isn't any.
    at_work: Option<Arc<Event>>,
    next: Option<Arc<Crew>>,
    /// How many are likely to join the next crew, and how long to wait for them.
    expected: usize,
    patience: Duration,
    /// Whether the last sync was fast.
    fast: bool,
}

/// Held by whoever is at work. Dropping it lets the next crew begin.
struct Shift<'a> {
    crews: &'a Crews,
    over: Arc<Event>,
    size: usize,
    /// How long the sync took.
    took: Duration,
}

impl Drop for Shift<'_> {
    fn drop(&mut self) {
        let mut state = self.crews.lock();
        // Those who are done now are likely to be back with their next commit in a
        // moment. If the next crew doesn't wait for them, the threads fall into two
        // groups that take turns, and wait twice as long.
        state.expected = self.size + state.next.as_ref().map_or(0, |crew| crew.jobs().len());
        state.patience = (self.took / PATIENCE).min(Duration::from_millis(1));
        state.fast = self.took < FAST;
        if state.next.is_none() {
            state.at_work = None;
        }
        drop(state);
        self.over.set();
    }
}

impl Crews {
    fn lock(&self) -> MutexGuard<'_, CrewsState> {
        // Nothing panics while holding this lock.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Has the work done and synced, by this thread or another. `act` does the
    /// work of one or several threads, which may take several calls. Then `sync`
    /// returns all results, and how long the sync took.
    pub fn submit<P: Default>(
        &self,
        work: Work<'_>,
        act: impl Fn(&mut P, &mut [Work<'_>]),
        sync: impl FnOnce(P) -> (Vec<Result<Outcome>>, Duration),
    ) -> Result<Outcome> {
        let mut state = self.lock();
        if state.at_work.is_none() && state.next.is_none() && (state.expected <= 1 || state.fast) {
            // Alone.
            let over = Arc::new(Event::default());
            state.at_work = Some(over.clone());
            drop(state);
            let mut shift = Shift { crews: self, over, size: 1, took: Duration::ZERO };
            let mut part = P::default();
            act(&mut part, &mut [work]);
            let (mut results, took) = sync(part);
            shift.took = took;
            return results.pop().unwrap_or(Err(Error::Poisoned));
        }
        if let Some(crew) = state.next.clone() {
            let mut jobs = crew.jobs();
            jobs.push(Job::Todo(work.into_owned()));
            let n = jobs.len();
            drop(jobs);
            if n == state.expected {
                crew.leader.unpark();
            }
            drop(state);
            crew.over.wait();
            return crew.result(n - 1);
        }
        let crew = Arc::new(Crew {
            leader: thread::current(),
            // The leader's own job, which it does right away.
            jobs: Mutex::new(vec![Job::Todo(Work::Nothing)]),
            over: Arc::new(Event::default()),
        });
        state.next = Some(crew.clone());
        let (at_work, fast) = (state.at_work.clone(), state.fast);
        drop(state);

        let mut part = P::default();
        act(&mut part, &mut [work]);
        if let Some(over) = at_work {
            let start = Instant::now();
            while fast && !cfg!(all(test, loom)) && !over.is_set() && start.elapsed() < FAST {
                std::thread::yield_now();
            }
            over.wait();
        }
        self.wait_for_others(&crew);
        let mut state = self.lock();
        // From here on nobody can join any more.
        state.next = None;
        state.at_work = Some(crew.over.clone());
        drop(state);
        let jobs = std::mem::take(&mut *crew.jobs());
        let mut shift =
            Shift { crews: self, over: crew.over.clone(), size: jobs.len(), took: Duration::ZERO };
        let todo = |job| match job {
            Job::Todo(work) => work,
            Job::Done(_) => Work::Nothing,
        };
        let mut works: Vec<_> = jobs.into_iter().skip(1).map(todo).collect();
        if !works.is_empty() {
            act(&mut part, &mut works);
        }
        let (results, took) = sync(part);
        shift.took = took;
        *crew.jobs() = results.into_iter().map(Job::Done).collect();
        drop(shift);
        crew.result(0)
    }

    fn wait_for_others(&self, crew: &Crew) {
        if cfg!(all(test, loom)) {
            // Has no clock.
            return;
        }
        let state = self.lock();
        let (expected, patience) = (state.expected, state.patience);
        drop(state);
        let start = Instant::now();
        while crew.jobs().len() < expected {
            let waited = start.elapsed();
            let Some(left) = patience.checked_sub(waited) else { break };
            if waited < Duration::from_micros(30) {
                std::thread::yield_now();
            } else {
                std::thread::park_timeout(left);
            }
        }
    }
}

/// Tracks how much of the log is on disk.
#[derive(Default)]
pub(crate) struct Gate {
    state: Mutex<GateState>,
    failed: AtomicBool,
    /// Held during a sync. The kernel reports a failed write to one sync only,
    /// so with two at once the wrong one might hear of it.
    one_sync: Mutex<()>,
}

#[derive(Default)]
struct GateState {
    durable: Pos,
    /// Goes up when the log turns out to be shorter than was thought.
    rewinds: u32,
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

    pub fn rewinds(&self) -> u32 {
        self.lock().rewinds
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

    /// Syncs what was written before this. That goes up to `pos`, unless the log
    /// has been rewound since there were so many `rewinds`.
    pub fn sync_to(&self, pos: Pos, rewinds: u32, io: &impl Storage) -> Result<()> {
        self.sync_now(io)?;
        let mut g = self.lock();
        if g.rewinds == rewinds {
            g.durable = g.durable.max(pos);
        }
        Ok(())
    }
}
