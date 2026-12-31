//! How threads that use a queue at the same time help each other.
//!
//! Only one thread at a time can use the engine. For work that isn't synced, the
//! others stand in line, and whoever has the engine does their work as well,
//! under one lock on the file and with one write.
//!
//! Work that has to be synced takes much longer. All who come during one sync form
//! a crew. The first of them syncs once for all as soon as that sync is over. If
//! syncs are fast it also does the work of the others just before that. If they
//! aren't, each does its own as soon as it comes, so that consumers don't have to
//! wait for a sync to see a message.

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

/// What came of some work, and how far the log goes with it if that has changed.
pub(crate) type Done = Result<(Output, Option<Pos>)>;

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
    Done(Done),
}

/// A thread's place in line. It gets the result there.
pub(crate) struct Ticket {
    thread: Thread,
    /// The last [`Call`], or 0.
    call: AtomicU32,
    turn: Mutex<Turn>,
    /// Whether it will be synced afterwards.
    pub sync: bool,
}

/// Going to sleep and being woken takes longer than most work. So a thread in line
/// first looks this many times whether it is done, for 10 to 100 microseconds.
const SPINS: u32 = if cfg!(all(test, loom)) { 0 } else { 2000 };

impl Ticket {
    pub fn new(work: Work<'static>, sync: bool) -> Arc<Ticket> {
        let (thread, turn) = (thread::current(), Mutex::new(Turn::InLine(work)));
        Arc::new(Ticket { thread, call: AtomicU32::new(0), turn, sync })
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

    pub fn done(&self, result: Done) {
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
    pub fn result(&self) -> Done {
        match std::mem::replace(&mut *self.turn(), Turn::Running) {
            Turn::Done(result) => result,
            _ => Err(Error::Poisoned),
        }
    }
}

// ---- work that is synced ----

/// Work that is done and not synced yet.
#[derive(Default)]
pub(crate) struct Part {
    pub results: Vec<Done>,
    /// How far the log goes with it, and how many rewinds there had been.
    pub last: Option<(Pos, u32)>,
}

impl Part {
    /// The outcomes, after a sync that began when all of this was written.
    fn settle(self, gate: &Gate, synced: bool) -> impl Iterator<Item = Result<Outcome>> {
        if let Some((pos, rewinds)) = self.last.filter(|_| synced) {
            gate.raise_since(pos, rewinds);
        }
        self.results.into_iter().map(move |result| {
            let (output, pos) = result?;
            Ok((output, if synced || pos.is_none() { Ok(()) } else { Err(Error::SyncFailed) }))
        })
    }
}

/// A crew waits for more threads to join it for at most this fraction of the time
/// that the last sync took.
const PATIENCE: u32 = 2;
/// Syncs that are faster than this are over before the threads have been woken and
/// are back, so waiting for them costs more than another sync. And work can wait
/// that long before it is even begun.
const FAST: Duration = Duration::from_micros(250);

/// Threads that share a sync.
struct Crew {
    /// The one that syncs, and that does the work which isn't done yet.
    leader: Thread,
    jobs: Mutex<Vec<Job>>,
    /// Set when all is done and synced.
    over: Arc<Event>,
}

enum Job {
    Todo(Work<'static>),
    /// The leader is at it.
    Begun,
    /// Whoever wants it synced has done it.
    Written,
    Over(Result<Outcome>),
}

impl Crew {
    fn jobs(&self) -> MutexGuard<'_, Vec<Job>> {
        // Nothing panics while holding this lock.
        self.jobs.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn result(&self, n: usize) -> Result<Outcome> {
        // Without a result, the leader has panicked.
        match self.jobs().get_mut(n).map(|job| std::mem::replace(job, Job::Begun)) {
            Some(Job::Over(result)) => result,
            _ => Err(Error::Poisoned),
        }
    }
}

/// Lets one thread at a time sync, for all who came before it began.
#[derive(Default)]
pub(crate) struct Crews {
    state: Mutex<CrewsState>,
}

#[derive(Default)]
struct CrewsState {
    /// Set when the crew, or the single thread, that syncs will be done. `None` if
    /// there isn't any.
    at_work: Option<Arc<Event>>,
    next: Option<Arc<Crew>>,
    /// How many are likely to join the next crew, and how long to wait for them.
    expected: usize,
    patience: Duration,
    /// How many times in a row it was in vain to wait for them. Then threads don't
    /// come back at once, and the wait gets shorter.
    in_vain: u32,
    /// Syncs take a while. Then each thread does its own work before it waits for
    /// one, so that consumers see a new message at once.
    slow: bool,
}

/// Held by whoever syncs. Dropping it lets the next crew begin.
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
        state.patience =
            (self.took / PATIENCE).min(Duration::from_millis(1)) / (1 << state.in_vain);
        state.slow = is_slow(self.took);
        if state.next.is_none() {
            state.at_work = None;
        }
        drop(state);
        self.over.set();
    }
}

#[cfg(not(all(test, loom)))]
fn is_slow(took: Duration) -> bool {
    took >= FAST
}

#[cfg(all(test, loom))]
thread_local! {
    /// `loom` has no clock, so the test says how syncs are.
    pub(crate) static SLOW: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(all(test, loom))]
fn is_slow(_: Duration) -> bool {
    SLOW.get()
}

/// What a leader has done so far.
#[derive(Default)]
struct Progress {
    part: Part,
    /// The jobs that `part` has the results of.
    done: Vec<usize>,
    /// How many jobs it has looked at.
    seen: usize,
}

impl Crews {
    fn lock(&self) -> MutexGuard<'_, CrewsState> {
        // Nothing panics while holding this lock.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Has the work done and synced, by this thread or another. `act` does the
    /// work of one or several threads. So does `join_in`, with whoever else is
    /// using the engine.
    pub fn submit(
        &self,
        work: Work<'_>,
        gate: &Gate,
        io: &impl Storage,
        act: impl Fn(&mut Part, &mut [Work<'_>]),
        join_in: impl Fn(Work<'_>) -> Part,
    ) -> Result<Outcome> {
        let sync = || {
            let start = Instant::now();
            (gate.sync_now(io).is_ok(), start.elapsed())
        };
        let outcome =
            |part: Part, synced| part.settle(gate, synced).next().unwrap_or(Err(Error::Poisoned));

        let mut work = Some(work);
        let mut part = Part::default();
        let mut state = self.lock();
        if cfg!(all(test, loom)) {
            state.slow |= is_slow(Duration::ZERO);
        }
        if state.slow
            && (state.at_work.is_some() || state.next.is_some())
            && let Some(work) = work.take()
        {
            drop(state);
            part = join_in(work);
            if part.last.is_none() {
                return outcome(part, true);
            }
            state = self.lock();
        }

        if state.at_work.is_none() && state.next.is_none() && (state.expected <= 1 || !state.slow) {
            // Alone.
            let over = Arc::new(Event::default());
            state.at_work = Some(over.clone());
            drop(state);
            let mut shift = Shift { crews: self, over, size: 1, took: Duration::ZERO };
            if work.is_some() {
                act(&mut part, work.as_mut_slice());
            }
            let mut synced = true;
            if part.last.is_some() {
                (synced, shift.took) = sync();
            }
            return outcome(part, synced);
        }

        if let Some(crew) = state.next.clone() {
            let written = work.is_none();
            let mut jobs = crew.jobs();
            jobs.push(work.map_or(Job::Written, |work| Job::Todo(work.into_owned())));
            let n = jobs.len();
            drop(jobs);
            if n == state.expected {
                crew.leader.unpark();
            }
            drop(state);
            crew.over.wait();
            let result = crew.result(n - 1);
            if written {
                // The leader only knows how the sync went.
                return result.and_then(|(_, synced)| outcome(part, synced.is_ok()));
            }
            return result;
        }

        let crew = Arc::new(Crew {
            leader: thread::current(),
            jobs: Mutex::new(vec![Job::Begun]),
            over: Arc::new(Event::default()),
        });
        state.next = Some(crew.clone());
        let (at_work, slow) = (state.at_work.clone(), state.slow);
        drop(state);
        if work.is_some() {
            act(&mut part, work.as_mut_slice());
        }
        let mut progress = Progress { part, done: vec![0], seen: 1 };
        if let Some(over) = at_work {
            if !slow && !Self::is_soon_over(&over) {
                // It has become slow. Those who come now see to themselves.
                self.lock().slow = true;
                self.do_jobs(&crew, &mut progress, &act);
            }
            over.wait();
        }
        self.wait_for_others(&crew);

        let mut state = self.lock();
        // From here on nobody can join any more.
        state.next = None;
        state.at_work = Some(crew.over.clone());
        drop(state);
        let size = crew.jobs().len();
        let mut shift = Shift { crews: self, over: crew.over.clone(), size, took: Duration::ZERO };
        self.do_jobs(&crew, &mut progress, &act);
        let Progress { part, done, .. } = progress;
        let mut synced = true;
        // Whoever has written something itself only comes here to have it synced.
        if part.last.is_some() || done.len() < size {
            (synced, shift.took) = sync();
        }
        let mut jobs = crew.jobs();
        for (n, outcome) in done.into_iter().zip(part.settle(gate, synced)) {
            jobs[n] = Job::Over(outcome);
        }
        for job in jobs.iter_mut().filter(|job| matches!(job, Job::Written)) {
            let synced = if synced { Ok(()) } else { Err(Error::SyncFailed) };
            *job = Job::Over(Ok((Output::Nothing, synced)));
        }
        drop(jobs);
        drop(shift);
        crew.result(0)
    }

    /// Does the jobs that have come since the last time.
    fn do_jobs(
        &self,
        crew: &Crew,
        progress: &mut Progress,
        act: impl Fn(&mut Part, &mut [Work<'_>]),
    ) {
        let mut works = Vec::new();
        let mut jobs = crew.jobs();
        for (n, job) in jobs.iter_mut().enumerate().skip(progress.seen) {
            if matches!(job, Job::Todo(_))
                && let Job::Todo(work) = std::mem::replace(job, Job::Begun)
            {
                works.push(work);
                progress.done.push(n);
            }
        }
        progress.seen = jobs.len();
        drop(jobs);
        if !works.is_empty() {
            act(&mut progress.part, &mut works);
        }
    }

    /// Waits as long as a fast sync takes, without going to sleep.
    fn is_soon_over(over: &Event) -> bool {
        let start = Instant::now();
        while !cfg!(all(test, loom)) && !over.is_set() && start.elapsed() < FAST {
            std::thread::yield_now();
        }
        over.is_set()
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
            let Some(left) = patience.checked_sub(waited) else {
                let mut state = self.lock();
                state.in_vain = (state.in_vain + 1).min(5);
                return;
            };
            if waited < Duration::from_micros(30) {
                std::thread::yield_now();
            } else {
                std::thread::park_timeout(left);
            }
        }
        if expected > 1 {
            self.lock().in_vain = 0;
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

    /// Like `raise`, unless the log has been rewound since there were so many
    /// `rewinds`.
    fn raise_since(&self, pos: Pos, rewinds: u32) {
        let mut g = self.lock();
        if g.rewinds == rewinds {
            g.durable = g.durable.max(pos);
        }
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
}
