//! Runs the queue through random histories on a simulated disk; see `sim`.
//!
//! A history is a series of choices: which operation, through which handle, how
//! large, and what goes wrong meanwhile. They come from a random number
//! generator in the tests here, and from the fuzzer in `internals::fuzz`.
//!
//! What goes wrong: processes die and the power goes, between operations or in
//! the middle of one, and again during recovery. Reads, writes and syncs fail.
//! The disk is full. Clocks jump, and differ between handles. At the end of
//! some histories, data that was safely on disk is damaged.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use crate::engine::{Batch, Engine, Receipt};
use crate::error::{Error, Result};
use crate::format::*;
use crate::message::{Message, NewMessage};
use crate::queue::{Core, Durability, Options};
use crate::sim::{Rot, SECTOR, SimFile, env};
use crate::storage::Storage;

/// Histories stay clear of bugs that are known and not fixed yet, so that they
/// can find others. Each has an ignored test of its own. To be removed with the
/// bug: a file whose creation was interrupted, or that lost its superblock or
/// first segment header, is created anew when it shouldn't, or not when it should.
const CREATION_BUGS: bool = true;
/// The same for damage to a claim, which loses the message without an error.
const CLAIM_BUG: bool = true;

/// Damage in several places, or a lost write, can end the log too early without
/// an error, or lead `skip_damaged` astray.
const DAMAGE_BUGS: bool = true;

/// Where the decisions of a history come from.
pub(crate) enum Choices<'a> {
    /// A random number generator, for so many steps.
    #[cfg_attr(not(test), allow(dead_code))]
    Random(u64, usize),
    /// Given bytes, until there are no more.
    Bytes(&'a [u8]),
}

impl Choices<'_> {
    pub(crate) fn next_step(&mut self) -> bool {
        match self {
            Choices::Random(_, 0) => false,
            Choices::Random(_, left) => {
                *left -= 1;
                true
            }
            Choices::Bytes(b) => !b.is_empty(),
        }
    }

    /// A number from 0 up to but not including `n`.
    pub(crate) fn below(&mut self, n: usize) -> usize {
        match self {
            Choices::Random(x, _) => {
                *x ^= *x << 13;
                *x ^= *x >> 7;
                *x ^= *x << 17;
                (*x % n as u64) as usize
            }
            Choices::Bytes(b) => {
                let len = if n <= 1 << 8 { 1 } else { 3 }.min(b.len());
                let (head, tail) = b.split_at(len);
                *b = tail;
                head.iter().fold(0, |x, &b| x << 8 | usize::from(b)) % n
            }
        }
    }

    pub(crate) fn one_in(&mut self, n: usize) -> bool {
        // Bytes that ran out are zeros, and those mean that nothing happens.
        self.below(n) == n - 1
    }

    pub(crate) fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.below(from.len())]
    }
}

fn options() -> Options {
    Options::new().segment_size(4096).busy_timeout(Duration::ZERO)
}

fn open_with(file: &SimFile, options: &Options) -> Result<Core<SimFile>> {
    // Whoever held the lock is gone.
    file.disk.lock().unwrap().locked = false;
    Core::open(file.clone(), options, || Ok(()))
}

/// Payload that says which message it belongs to.
fn payload(tag: u64, len: usize) -> Vec<u8> {
    let mut p = tag.to_le_bytes().to_vec();
    p.resize(8 + len, tag as u8);
    p
}

fn tag_of(p: &[u8]) -> u64 {
    let tag = u64::from_le_bytes(p[..8].try_into().unwrap());
    assert!(p[8..].iter().all(|&b| b == tag as u8), "payload of {tag} is damaged");
    tag
}

/// What is in a queue. The tag of a message is its id less one.
#[derive(Default, Clone, PartialEq, Debug)]
pub(crate) struct State {
    /// How often each message has been delivered, so 0 for those that wait for
    /// their first delivery. The others are leased.
    pub(crate) messages: BTreeMap<u64, u32>,
    pub(crate) next_tag: u64,
}

impl State {
    fn of(core: &Core<SimFile>) -> Result<State> {
        let mut state = State::default();
        let mut last_fresh = 0;
        core.with(|e| {
            state.next_tag = e.next_id() - 1;
            e.for_each(|m| {
                let tag = tag_of(&m);
                assert_eq!(m.id(), tag + 1, "message changed its id");
                let twice = state.messages.insert(tag, m.attempts() - 1).is_some();
                assert!(!twice, "message {tag} is there twice");
                if m.attempts() == 1 {
                    assert!(m.id() > last_fresh, "ids out of order");
                    last_fresh = m.id();
                }
            })
        })?;
        Ok(state)
    }

    fn leased(&self) -> impl Iterator<Item = (u64, u32)> {
        self.messages.iter().map(|(tag, n)| (*tag, *n)).filter(|(_, n)| *n > 0)
    }
}

/// Earliest and latest time at which a lease may end, as far as the test knows.
pub(crate) type Ends = (u64, u64);

fn either(a: Ends, b: Ends) -> Ends {
    (a.0.min(b.0), a.1.max(b.1))
}

/// What must be in the queue, whatever happened to it.
#[derive(Default, Clone)]
pub(crate) struct Ledger {
    pub(crate) now: State,
    /// Every state since the last sync. Power loss may lead back to any.
    past: Vec<Rc<State>>,
    /// When the current leases end.
    pub(crate) ends: BTreeMap<u64, Ends>,
    /// The same for all leases ever, by tag and attempt, since power loss can
    /// bring one back as it was before it was moved.
    all_ends: BTreeMap<(u64, u32), Ends>,
    /// A write failed since the last sync. Part of it may be on disk, or all of
    /// it, and then the operation has happened if the power goes.
    unsure: bool,
}

/// No operation touches more messages than this.
const MOST: usize = 20;

impl Ledger {
    /// Notes that a commit led to the state that this has now.
    fn commit(&mut self) {
        self.past.push(Rc::new(self.now.clone()));
    }

    pub(crate) fn all_synced(&mut self) {
        self.past.clear();
        self.commit();
        self.unsure = false;
    }

    pub(crate) fn push(&mut self, count: usize) {
        for _ in 0..count {
            self.now.messages.insert(self.now.next_tag, 0);
            self.now.next_tag += 1;
        }
        self.commit();
    }

    pub(crate) fn remove(&mut self, tags: impl IntoIterator<Item = u64>) {
        for tag in tags {
            assert!(self.now.messages.remove(&tag).is_some(), "message {tag} was gone already");
            self.ends.remove(&tag);
        }
        self.commit();
    }

    pub(crate) fn lend(&mut self, tag: u64, attempt: u32, ends: Ends) {
        self.now.messages.insert(tag, attempt);
        self.ends.insert(tag, ends);
        self.all_ends.entry((tag, attempt)).and_modify(|e| *e = either(*e, ends)).or_insert(ends);
    }

    /// Checks that messages handed out between two times, for good or for so
    /// long, are the ones that were next, and notes that. There must be `wanted`
    /// of them, unless there weren't as many.
    pub(crate) fn deliver(
        &mut self,
        got: &[Message],
        lease: Option<u64>,
        (start, end): Ends,
        wanted: usize,
    ) {
        let State { messages, .. } = &self.now;
        let mut fresh = messages.iter().filter(|(_, n)| **n == 0).map(|(tag, _)| *tag);
        let due = self.ends.values().filter(|ends| ends.1 <= start).count();
        let available = fresh.clone().take(wanted).count() + due;
        assert!(got.len() >= wanted.min(available), "{} of {available} messages", got.len());
        let mut deliveries = Vec::new();
        for m in got {
            let tag = m.id() - 1;
            if let Some(ends) = self.ends.get(&tag) {
                assert!(ends.0 <= end, "message {tag} is still on loan");
                assert!(!matches!(deliveries.last(), Some((_, 1))), "new ones come last");
            } else {
                assert_eq!(fresh.next(), Some(tag), "not the next message");
            }
            assert_eq!(m.attempts(), messages[&tag] + 1);
            deliveries.push((tag, m.attempts()));
        }
        if got.is_empty() {
            return;
        }
        if let Some(ms) = lease {
            for (tag, attempt) in deliveries {
                self.lend(tag, attempt, (start + ms, end + ms));
            }
            self.commit();
        } else {
            self.remove(deliveries.into_iter().map(|(tag, _)| tag));
        }
    }

    /// Checks what a crash left against the ledger, then makes the ledger match.
    /// If something was going on that would have led to `after`, it must have
    /// happened completely or not at all.
    ///
    /// Without power loss, that is all that can be open. With it, commits since
    /// the last sync may be missing, but only the last ones: the state must be
    /// one that the queue was in.
    fn check_after_crash(&mut self, after: Option<Ledger>, core: &Core<SimFile>, power: bool) {
        let found = State::of(core).unwrap();
        let after = after.unwrap_or_else(|| self.clone());
        let known = if power {
            self.past.iter().chain(&after.past).any(|past| **past == found)
        } else {
            found == self.now || found == after.now
        };
        if !known {
            let near = |past: &State| {
                let lost = past.messages.keys().filter(|t| !found.messages.contains_key(t));
                let new = found.messages.keys().filter(|t| !past.messages.contains_key(t));
                lost.count() <= MOST && new.into_iter().all(|tag| *tag >= past.next_tag)
            };
            let excused = power && self.unsure && self.past.iter().any(|past| near(past));
            assert!(
                excused,
                "the queue was never in this state\nfound {found:?}\nbefore {:?}\nafter {:?}",
                self.now, after.now
            );
        }
        let mut ends = BTreeMap::new();
        for (tag, attempt) in found.leased() {
            let of = |book: &Ledger| {
                if power {
                    return book.all_ends.get(&(tag, attempt)).copied();
                }
                book.ends.get(&tag).copied().filter(|_| book.now.messages[&tag] == attempt)
            };
            let both = match (of(self), of(&after)) {
                (Some(a), Some(b)) => either(a, b),
                (a, b) => a.or(b).unwrap_or((0, u64::MAX)),
            };
            // It may be the claim that failed.
            let both = if power && self.unsure { (0, u64::MAX) } else { both };
            ends.insert(tag, (attempt, both));
        }
        self.now = found;
        self.ends.clear();
        ends.into_iter().for_each(|(tag, (attempt, ends))| self.lend(tag, attempt, ends));
        self.all_synced();
    }
}

/// One open queue, as if in a process of its own.
struct Handle {
    core: Core<SimFile>,
    file: SimFile,
    /// How far its clock is off.
    skew: i64,
}

/// What a history may go through at each step, with how often it does so if
/// nothing says otherwise.
#[derive(Clone, Copy)]
enum Step {
    Push,
    Batch,
    Pop,
    Claim,
    Ack,
    /// Moves the end of a lease.
    Move,
    Sync,
    Shrink,
    Verify,
    Reopen,
    Clock,
    Crash,
}

const STEPS: [(Step, usize); 12] = [
    (Step::Push, 30),
    (Step::Batch, 15),
    (Step::Pop, 20),
    (Step::Claim, 13),
    (Step::Ack, 10),
    (Step::Move, 4),
    (Step::Sync, 2),
    (Step::Shrink, 2),
    (Step::Verify, 2),
    (Step::Reopen, 3),
    (Step::Clock, 3),
    (Step::Crash, 5),
];

/// What can go wrong during a step.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    /// Death at some write, sync or truncation.
    Die,
    /// Some reads fail.
    Read,
    /// A write fails after some of its bytes.
    Write,
    /// The disk is full.
    Full,
    /// Every sync fails, having written some sectors and dropped the others.
    Sync,
}

const FAULTS: [Fault; 5] = [Fault::Die, Fault::Read, Fault::Write, Fault::Full, Fault::Sync];

struct History<'a> {
    rng: Choices<'a>,
    options: Options,
    /// Sizes of payloads are relative to this.
    segment: usize,
    exclusive: bool,
    file: SimFile,
    handles: Vec<Handle>,
    book: Ledger,
    held: Vec<Receipt>,
    /// Payload lengths of all messages it tried to push, by tag.
    sent: BTreeMap<u64, BTreeSet<usize>>,
    uuid: u64,
    /// How many of 100 steps have a fault, and which.
    faults: (usize, Vec<Fault>),
}

/// Runs one history. Every history has its own mix of operations and faults,
/// because some bugs need many of one kind and none of another ("swarm
/// testing").
pub(crate) fn run_history(mut rng: Choices, seed: u64) {
    env::seed(seed);
    let shape = rng.below(256);
    let exclusive = shape & 3 == 3;
    let segment = [4096, 4096, 4096, 4096, 4096, 8192, 16384, 65536][shape >> 2 & 7];
    let rots = shape >> 5 & 3 == 3;
    let mut weights = [0; STEPS.len()];
    for (weight, (_, usual)) in weights.iter_mut().zip(STEPS) {
        *weight = usual * rng.pick(&[2, 2, 2, 2, 0, 1, 6, 12]);
    }
    if weights.iter().all(|&w| w == 0) {
        weights[0] = 1;
    }
    let often = rng.pick(&[20, 0, 5, 60]);
    let which = rng.below(1 << FAULTS.len());
    let mut kinds: Vec<Fault> =
        (0..FAULTS.len()).filter(|i| which >> i & 1 == 1).map(|i| FAULTS[i]).collect();
    if kinds.is_empty() {
        kinds = FAULTS.to_vec();
    }

    let options = options().segment_size(segment).exclusive(exclusive);
    let mut h = History {
        rng,
        options,
        segment: segment as usize,
        exclusive,
        file: SimFile::default(),
        handles: Vec::new(),
        book: Ledger::default(),
        held: Vec::new(),
        sent: BTreeMap::new(),
        uuid: 0,
        faults: (often, kinds),
    };
    if h.rng.one_in(4) {
        // Dies while creating the file.
        h.file.die_at(h.rng.below(4), h.rng.below(10_000));
        open_with(&h.file, &h.options).unwrap();
        let corpse = h.file.corpse().unwrap_or(h.file.kill());
        if CREATION_BUGS {
            h.file = corpse.power_loss(|n| h.rng.below(n));
        } else {
            h.crash(corpse);
        }
    }
    h.open_all();
    while h.rng.next_step() && !(rots && h.rng.one_in(64)) {
        let mut at = h.rng.below(weights.iter().sum());
        let step = STEPS.iter().zip(weights).find(|(_, weight)| {
            let here = at < *weight;
            at = at.wrapping_sub(*weight);
            here
        });
        h.step(step.unwrap().0.0);
    }
    if rots {
        Rotten::new(h).run();
    } else {
        let core = open_with(&h.file.kill(), &h.options).unwrap();
        h.book.check_after_crash(None, &core, false);
    }
}

impl History<'_> {
    fn level(&mut self) -> Durability {
        self.rng.pick(&[Durability::Os, Durability::Os, Durability::Full])
    }

    /// Without the exclusive lock, several handles take turns, as if they were
    /// in different processes, and each has to notice what the others did.
    fn open_all(&mut self) {
        self.handles.clear();
        for _ in 0..if self.exclusive { 1 } else { 3 } {
            let handle = self.open(0).unwrap();
            self.handles.push(handle);
        }
        self.uuid = self.ask(0, |e| Ok(e.uuid()));
    }

    /// The payload of a new message.
    fn payload(&mut self, tag: u64, below: usize) -> Vec<u8> {
        let len = self.rng.below(below);
        self.sent.entry(tag).or_default().insert(len);
        payload(tag, len)
    }

    fn open(&mut self, skew: i64) -> Result<Handle> {
        env::skew(skew);
        let file = self.file.open_again();
        let core = open_with(&file, &self.options)?;
        // Opening makes everything durable that it finds.
        self.book.all_synced();
        if self.exclusive {
            // It also ends all leases.
            for (tag, (_, latest)) in self.book.ends.clone() {
                let attempt = self.book.now.messages[&tag];
                self.book.lend(tag, attempt, (0, latest.min(env::clock())));
            }
        }
        Ok(Handle { core, file, skew })
    }

    /// Opens handle `n` again, whatever happened to it.
    fn reopen(&mut self, n: usize) {
        self.handles[n] = self.open(self.handles[n].skew).unwrap();
    }

    /// Calls `f` with handle `n`, where nothing is made to fail.
    fn ask<R>(&mut self, n: usize, f: impl Fn(&mut Engine<SimFile>) -> Result<R>) -> R {
        env::skew(self.handles[n].skew);
        match self.handles[n].core.with(&f) {
            // It learned of a sync that failed for another handle.
            Err(Error::SyncFailed) => {
                self.reopen(n);
                self.handles[n].core.with(f).unwrap()
            }
            other => other.unwrap(),
        }
    }

    /// What the next process finds after a crash, or after several, because it
    /// may die while recovering. Returns whether the power went, too.
    fn crash(&mut self, file: SimFile) -> bool {
        self.handles.clear();
        self.file = file;
        let mut any_power = false;
        loop {
            let power = self.rng.below(2) == 1;
            any_power |= power;
            let rng = &mut self.rng;
            self.file =
                if power { self.file.power_loss(|n| rng.below(n)) } else { self.file.kill() };
            if self.rng.below(3) != 2 {
                return any_power;
            }
            self.file.die_at(self.rng.below(4), self.rng.below(100_000));
            open_with(&self.file, &self.options).unwrap();
            self.file = self.file.corpse().unwrap_or(self.file.clone());
        }
    }

    fn step(&mut self, step: Step) {
        let n = self.rng.below(self.handles.len());
        let before = self.book.clone();
        let mut fault = None;
        let may_fail = !matches!(step, Step::Clock | Step::Crash);
        if may_fail && self.rng.below(100) >= 100 - self.faults.0 {
            let kinds = std::mem::take(&mut self.faults.1);
            fault = Some(self.rng.pick(&kinds));
            self.faults.1 = kinds;
            match fault.unwrap() {
                Fault::Die => self.file.die_at(self.rng.below(5), self.rng.below(100_000)),
                Fault::Read => {
                    let reads = (self.rng.below(6), self.rng.pick(&[1, 1, 2, 1000]));
                    self.file.disk.lock().unwrap().fail_read = Some(reads);
                }
                Fault::Write => {
                    let write = (self.rng.below(3), self.rng.below(100_000));
                    self.file.disk.lock().unwrap().fail_write = Some(write);
                }
                Fault::Full => {
                    let len = self.file.len().unwrap() as usize;
                    let len = (len + self.rng.below(900)).saturating_sub(100);
                    self.file.disk.lock().unwrap().max_len = Some(len);
                }
                Fault::Sync => {
                    let which = self.rng.below(1 << 24) as u64;
                    self.file.disk.lock().unwrap().fail_sync =
                        Some(which << 40 | which << 20 | which);
                }
            }
        }

        env::skew(self.handles[n].skew);
        let news = self.handles[n].file.has_bad_news();
        let result = match step {
            Step::Push => {
                let level = self.level();
                let p = self.payload(self.book.now.next_tag, self.segment / 6);
                let id = self.handles[n].core.push(NewMessage::new(&p), level);
                if let Ok(id) = id {
                    assert_eq!(id, self.book.now.next_tag + 1);
                }
                self.pushed(n, 1, level, id.map(drop))
            }
            Step::Batch => {
                let level = self.level();
                let count = self.rng.below(12);
                // Now and then a batch that needs several slots.
                let size = self.segment * self.rng.pick(&[1, 1, 1, 1, 1, 14]) / 20;
                let batch: Vec<Vec<u8>> = (0..count)
                    .map(|i| self.payload(self.book.now.next_tag + i as u64, size))
                    .collect();
                let encoded = Batch::encode(batch.iter().map(|p| (0, 0, &p[..])), false).unwrap();
                let ids = self.handles[n].core.push_batch(encoded, level);
                if let Ok(ids) = &ids {
                    let first = self.book.now.next_tag + 1;
                    assert_eq!(*ids, first..first + count as u64);
                }
                self.pushed(n, count, level, ids.map(drop))
            }
            Step::Pop => {
                let level = self.level();
                self.take(n, None, level, fault)
            }
            Step::Claim => {
                let lease = self.rng.pick(&[1 << 30, 1 << 30, 0, 5]);
                self.take(n, Some(lease), Durability::Os, fault)
            }
            Step::Ack => self.ack(n),
            Step::Move => self.move_lease(n),
            Step::Sync => {
                let result = self.handles[n].core.sync();
                if result.is_ok() {
                    // If all commits were synced already, it does nothing, and
                    // that isn't enough for what an operation that failed left.
                    let unsure = self.book.unsure && self.book.past.len() == 1;
                    self.book.all_synced();
                    self.book.unsure = unsure;
                }
                result
            }
            Step::Shrink => {
                let result = self.handles[n].core.with(|e| e.shrink());
                if result.is_ok() {
                    self.book.all_synced();
                }
                result
            }
            Step::Verify => {
                State::of(&self.handles[n].core).map(|state| assert_eq!(state, self.book.now))
            }
            Step::Reopen => {
                let skew = self.rng.pick(&[0, 0, 3, -3, 1 << 31, -(1 << 31)]);
                self.handles[n].file.unlock().unwrap();
                self.open(skew).map(|handle| self.handles[n] = handle)
            }
            Step::Clock => {
                env::jump(self.rng.pick(&[1, 10, 1 << 31, -1, -10, -(1 << 31)]));
                Ok(())
            }
            Step::Crash => {
                let power = self.crash(self.file.kill());
                self.after_crash(None, power);
                Ok(())
            }
        };
        self.file.heal();

        if let Some(corpse) = self.file.corpse() {
            let power = self.crash(corpse);
            let after = std::mem::replace(&mut self.book, before);
            self.after_crash(Some(after), power);
        } else if let Err(e) = result {
            match e {
                Error::SyncFailed => assert!(fault == Some(Fault::Sync) || news, "{e}"),
                Error::Io(_) => {
                    assert!(matches!(fault, Some(Fault::Read | Fault::Write | Fault::Full)), "{e}");
                    // It didn't happen, which is checked below.
                    if fault != Some(Fault::Read) {
                        self.book.unsure = true;
                    }
                }
                _ => panic!("{e}"),
            }
            if matches!(e, Error::SyncFailed) || matches!(step, Step::Reopen) {
                // Nothing goes on with a handle that couldn't sync.
                self.reopen(n);
            }
        }
        let n = self.rng.below(self.handles.len());
        let stats = self.ask(n, |e| e.stats());
        let next_tag = self.ask(n, |e| Ok(e.next_id())) - 1;
        let leased = self.book.ends.len() as u64;
        let fresh = self.book.now.messages.len() as u64 - leased;
        let expected = (fresh, leased, self.book.now.next_tag);
        assert_eq!((stats.ready, stats.in_flight, next_tag), expected);
    }

    fn after_crash(&mut self, after: Option<Ledger>, power: bool) {
        // Every handle's clock may differ from now on.
        env::skew(0);
        let file = self.file.open_again();
        let core = open_with(&file, &self.options.clone().exclusive(false)).unwrap();
        self.book.check_after_crash(after, &core, power);
        drop(core);
        self.open_all();
    }

    /// Whether a push or an acknowledgement that failed happened all the same.
    /// Only a failed sync leaves that open.
    fn landed(&mut self, n: usize, e: &Error, done: impl Fn(&Engine<SimFile>) -> bool) -> bool {
        self.file.heal();
        if matches!(e, Error::SyncFailed) {
            self.reopen(n);
        }
        let landed = self.ask(n, |e| Ok(done(e)));
        assert!(!landed || matches!(e, Error::SyncFailed), "it failed ({e}) and was done");
        landed
    }

    fn pushed(&mut self, n: usize, count: usize, level: Durability, r: Result<()>) -> Result<()> {
        let id = self.book.now.next_tag + 1;
        let done = match &r {
            Ok(()) => true,
            Err(e) => self.landed(n, e, |e| e.next_id() > id),
        };
        if done {
            self.book.push(count);
        }
        if r.is_ok() && level == Durability::Full && count > 0 {
            self.book.all_synced();
        }
        r
    }

    /// Takes messages, and checks that they are the right ones.
    fn take(
        &mut self,
        n: usize,
        lease: Option<u64>,
        level: Durability,
        fault: Option<Fault>,
    ) -> Result<()> {
        let max = 1 + self.rng.below(8);
        let core = &self.handles[n].core;
        let mut got: Vec<Message> = Vec::new();
        let start = env::clock();
        let result = core.take(max, lease, level, |m| got.push(m));
        let end = env::clock();

        let complete = result.is_ok() && fault != Some(Fault::Read);
        self.book.deliver(&got, lease, (start, end), if complete { max } else { 0 });
        for m in &got {
            assert_eq!(m.id(), tag_of(m) + 1, "message changed its id");
            if lease.is_some() {
                let (id, attempt) = (m.id(), m.attempts());
                self.held.push(Receipt { queue: self.uuid, id, attempt });
            }
        }
        if result.is_ok() && level == Durability::Full && !got.is_empty() {
            self.book.all_synced();
        }
        result
    }

    fn ack(&mut self, n: usize) -> Result<()> {
        let level = self.level();
        let count = self.rng.below(self.held.len().min(MOST) + 1);
        let some: Vec<Receipt> =
            (0..count).map(|_| self.held.swap_remove(self.rng.below(self.held.len()))).collect();
        // Only the latest delivery of a message can acknowledge it.
        let valid: BTreeSet<u64> =
            some.iter().filter(|r| self.is_valid(r)).map(|r| r.id - 1).collect();
        let result = self.handles[n].core.ack(&some, level);
        let done = match &result {
            Ok(acked) => {
                assert_eq!(*acked, valid.len());
                true
            }
            Err(e) => {
                let left = (self.book.now.messages.len() - valid.len()) as u64;
                !valid.is_empty() && self.landed(n, e, |e| e.len() == left)
            }
        };
        if done {
            self.book.remove(valid.iter().copied());
        }
        if result.is_ok() && level == Durability::Full && !valid.is_empty() {
            self.book.all_synced();
        }
        result.map(drop)
    }

    fn is_valid(&self, r: &Receipt) -> bool {
        self.book.now.messages.get(&(r.id - 1)) == Some(&r.attempt)
    }

    /// Extends a lease, or gives the message back.
    fn move_lease(&mut self, n: usize) -> Result<()> {
        if self.held.is_empty() {
            return Ok(());
        }
        let receipt = self.held[self.rng.below(self.held.len())];
        let ms = self.rng.pick(&[1 << 30, 0, 5]);
        let start = env::clock();
        let result = self.handles[n].core.set_deadline(&receipt, Duration::from_millis(ms));
        let ends = (start + ms, env::clock() + ms);
        let valid = self.is_valid(&receipt);
        let tag = receipt.id - 1;
        match result {
            Ok(()) => {
                assert!(valid);
                self.book.lend(tag, receipt.attempt, ends);
            }
            Err(Error::LeaseLost) => {
                assert!(!valid);
                return Ok(());
            }
            // Not checked whether it happened, so expect either.
            Err(_) if valid => {
                let ends = either(self.book.ends[&tag], ends);
                self.book.lend(tag, receipt.attempt, ends);
            }
            Err(_) => {}
        }
        result
    }
}

/// A history that goes on after damage to data that was on disk.
///
/// Now it is not known what is in the queue. But it must not hand out anything
/// that wasn't pushed. And if a message that was on disk is not handed out in
/// the end, an error must have been reported, and `skip_damaged` must have
/// counted it.
///
/// There is one exception, see "Known limits" in docs/design.md. If nothing that
/// is left says that a damaged commit had been on disk, it looks like one that
/// was never finished, and the log ends there.
struct Rotten<'a> {
    h: History<'a>,
    /// Messages that may not get lost without a word.
    must: BTreeSet<u64>,
    /// Those of them that aren't on disk, so power loss is an excuse.
    loose: BTreeSet<u64>,
    /// Whether there is damage that the exception applies to.
    may_shorten: bool,
    seen: BTreeSet<u64>,
    errors: usize,
    skipped: u64,
    /// The damage, to print if something is wrong.
    damage: Vec<(usize, Rot)>,
}

impl<'a> Rotten<'a> {
    fn new(mut h: History<'a>) -> Self {
        (0..h.handles.len()).for_each(|n| h.reopen(n));
        // Reopening synced everything. Leave something that isn't.
        for _ in 0..h.rng.below(4) {
            let p = h.payload(h.book.now.next_tag, h.segment / 6);
            let result = h.handles[0].core.push(NewMessage::new(&p), Durability::Os);
            h.pushed(0, 1, Durability::Os, result.map(drop)).unwrap();
        }
        // From here on, only what was handed out after the damage counts.
        h.held.clear();
        let tail = h.ask(0, |e| Ok(e.tail()));
        if h.rng.below(2) == 1 {
            h.handles.clear();
        }

        let content = |h: &History| h.file.disk.lock().unwrap().current.clone();
        let good = content(&h);
        let log = Log::read(&good, tail);
        let mut damage = Vec::new();
        for _ in 0..1 + h.rng.below(3) {
            let sectors = good.len() / SECTOR;
            let how = match h.rng.below(5) {
                0 => Rot::Flip(h.rng.below(SECTOR * 8)),
                1 => Rot::Zeros,
                2 => Rot::Junk(h.rng.below(256) as u8),
                3 => Rot::Stale,
                _ => Rot::CopyOf(h.rng.below(sectors)),
            };
            let at = h.rng.below(sectors);
            if DAMAGE_BUGS && (!damage.is_empty() || matches!(how, Rot::Stale)) {
                continue;
            }
            if CREATION_BUGS && (at == 0 || at == DATA_START as usize / SECTOR) {
                continue;
            }
            // Outside of the log, a lost write can bring back the start of a
            // segment that was given up. That is not something to survive.
            if matches!(how, Rot::Stale) && !log.covers(at) {
                continue;
            }
            h.file.rot(at, how);
            damage.push((at, how));
        }
        let unsynced: BTreeSet<usize> =
            h.file.disk.lock().unwrap().versions.keys().copied().collect();
        let end = log.may_end_at(&good, &content(&h), &unsynced);
        let safe = |tag| h.book.past.iter().all(|past| past.messages.contains_key(tag));
        let mut must: BTreeSet<u64> = h.book.now.messages.keys().copied().collect();
        if CLAIM_BUG {
            let claimed = log.claimed_in_damage(&good, &content(&h));
            must.retain(|tag| !claimed.contains(tag));
        }
        Rotten {
            loose: must.iter().filter(|tag| !safe(tag)).copied().collect(),
            must: must
                .into_iter()
                .filter(|tag| end.is_none_or(|end| log.find(tag + 1) < end))
                .collect(),
            may_shorten: end.is_some(),
            seen: BTreeSet::new(),
            errors: 0,
            skipped: 0,
            damage,
            h,
        }
    }

    /// Notes an error that damage explains.
    fn check<R>(&mut self, result: Result<R>) -> Option<R> {
        match result {
            Ok(r) => return Some(r),
            Err(Error::Corrupt { .. }) => self.errors += 1,
            Err(e) => panic!("{e} after {:?}", self.damage),
        }
        None
    }

    /// Opens all handles that aren't. Returns `false` if the file is beyond use,
    /// and says so.
    fn open(&mut self) -> bool {
        while self.h.handles.is_empty() || !self.h.exclusive && self.h.handles.len() < 3 {
            match self.h.open(0) {
                Ok(handle) => self.h.handles.push(handle),
                Err(
                    Error::Corrupt { .. }
                    | Error::NotAQueue
                    | Error::LegacyJavaFile
                    | Error::UnsupportedVersion(_),
                ) => return false,
                Err(e) => panic!("{e} after {:?}", self.damage),
            }
        }
        true
    }

    fn got(&mut self, messages: Vec<Message>) {
        for m in messages {
            let tag = tag_of(&m);
            assert_eq!(m.id(), tag + 1, "message changed its id");
            let lens = self.h.sent.get(&tag);
            assert!(lens.is_some_and(|l| l.contains(&(m.len() - 8))), "{m:?} was never pushed");
            self.seen.insert(tag);
        }
    }

    fn run(mut self) {
        for _ in 0..self.h.rng.below(40) {
            if !self.open() {
                return;
            }
            self.step();
        }
        // Take out all that is left.
        if !self.open() {
            return;
        }
        env::jump(1 << 41);
        let core = &self.h.handles.pop().unwrap().core;
        for round in 0.. {
            assert!(round < 10_000, "gets nowhere after {:?}", self.damage);
            let mut got = Vec::new();
            let result = core.take(5, None, Durability::Os, |m| got.push(m));
            let empty = got.is_empty();
            self.got(got);
            if self.check(result).is_none() {
                match core.with(|e| e.skip_damaged()) {
                    Ok(n) => self.skipped += n,
                    // Not even the first segment can be found.
                    Err(Error::Corrupt { .. }) => return,
                    Err(e) => panic!("{e} after {:?}", self.damage),
                }
            } else if empty {
                break;
            }
        }
        let lost: Vec<_> = self.must.difference(&self.seen).collect();
        let (errors, skipped) = (self.errors, self.skipped);
        assert!(
            lost.len() as u64 <= skipped,
            "{lost:?} lost with {errors} errors and {skipped} skipped after {:?}",
            self.damage
        );
    }

    fn step(&mut self) {
        let n = self.h.rng.below(self.h.handles.len());
        env::skew(self.h.handles[n].skew);
        let level = self.h.level();
        let step = self.h.rng.below(16);
        let core = &self.h.handles[n].core;
        match step {
            0..4 => {
                // Following another handle and noticing damage can take two calls.
                let _ = core.with(|e| Ok(e.next_id()));
                let Some(next_id) = self.check(core.with(|e| Ok(e.next_id()))) else { return };
                let p = self.h.payload(next_id - 1, self.h.segment / 6);
                let result = self.h.handles[n].core.push(NewMessage::new(&p), level);
                let Some(id) = self.check(result) else { return };
                assert_eq!(id, next_id);
                self.seen.remove(&(id - 1));
                if !self.may_shorten {
                    self.must.insert(id - 1);
                    self.loose.insert(id - 1);
                }
                if level == Durability::Full {
                    self.loose.clear();
                }
            }
            4..10 => {
                let mut got = Vec::new();
                let lease = [None, Some(0), Some(1 << 30)][step % 3];
                let max = 1 + self.h.rng.below(8);
                let core = &self.h.handles[n].core;
                let result = core.take(max, lease, level, |m| got.push(m));
                if lease.is_some() {
                    self.h.held.extend(got.iter().map(|m| Receipt {
                        queue: self.h.uuid,
                        id: m.id(),
                        attempt: m.attempts(),
                    }));
                }
                self.got(got);
                self.check(result);
            }
            10 => {
                let held = std::mem::take(&mut self.h.held);
                self.check(core.ack(&held, level));
            }
            11 => {
                let result = core.with(|e| e.skip_damaged());
                self.skipped += self.check(result).unwrap_or(0);
            }
            12 => {
                let result = core.with(|e| e.for_each(|_| {}));
                self.check(result);
            }
            13 => {
                let result = core.with(|e| e.shrink());
                self.check(result);
            }
            14 => drop(self.h.handles.remove(n)),
            _ => {
                self.h.handles.clear();
                self.h.file = self.h.file.kill();
                if self.h.rng.below(2) == 1 {
                    let rng = &mut self.h.rng;
                    self.h.file = self.h.file.power_loss(|n| rng.below(n));
                    self.must.retain(|tag| !self.loose.contains(tag));
                }
            }
        }
    }
}

/// The frames in a file, found by following the format alone.
struct Log {
    frames: Vec<LogFrame>,
}

struct LogFrame {
    /// Segment and offset in it.
    pos: (u64, u64),
    segment: SegmentHeader,
    /// Where its segment starts in the file.
    base: usize,
    header: FrameHeader,
}

impl LogFrame {
    /// Whether these bytes at the place of the frame and of the segment header
    /// are the same.
    fn is_same(&self, a: &[u8], b: &[u8]) -> bool {
        let header = self.base..self.base + SEGMENT_HEADER_LEN;
        a.get(header.clone()) == b.get(header) && a.get(self.bytes()) == b.get(self.bytes())
    }

    fn bytes(&self) -> std::ops::Range<usize> {
        let start = self.base + self.pos.1 as usize;
        start..start + FRAME_HEADER_LEN + self.header.body_len as usize
    }
}

impl Log {
    /// Reads all segments that are still whole, up to `tail`.
    fn read(content: &[u8], tail: (u64, u64)) -> Log {
        let sb = Superblock::decode(content.first_chunk().unwrap()).unwrap();
        let mut frames = Vec::new();
        for (slot, base) in
            (DATA_START as usize..content.len()).step_by(sb.segment_size as usize).enumerate()
        {
            let header = SegmentHeader::decode(&content[base..], sb.uuid, slot as u32);
            let Some(segment) = header.filter(|h| h.seq <= tail.0) else { continue };
            let key = segment.key(sb.uuid);
            let (mut off, mut prev) = (SEGMENT_HEADER_LEN as u64, key);
            let end = u64::from(segment.slots) * u64::from(sb.segment_size);
            while off < end && (segment.seq, off) < tail {
                let rest = content.get(base + off as usize..).unwrap_or(&[]);
                let place = Place { segment: key, off };
                let Some(header) = FrameHeader::decode(rest, place) else { break };
                let body = rest[FRAME_HEADER_LEN..].get(..header.body_len as usize);
                if header.prev != prev || !body.is_some_and(|body| header.body_ok(body)) {
                    break;
                }
                frames.push(LogFrame { pos: (segment.seq, off), segment, base, header });
                (off, prev) = (off + header.frame_len(), header.crc);
                if header.flags & FLAG_END != 0 {
                    break;
                }
            }
        }
        frames.sort_by_key(|f| f.pos);
        Log { frames }
    }

    /// Whether any part of the log is in this sector.
    fn covers(&self, sector: usize) -> bool {
        let covers = |b: std::ops::Range<usize>| {
            (b.start / SECTOR..b.end.div_ceil(SECTOR)).contains(&sector)
        };
        self.frames.iter().any(|f| covers(f.bytes()) || sector == f.base / SECTOR)
    }

    /// Where the message with this id is.
    fn find(&self, id: u64) -> (u64, u64) {
        let holds = |h: &FrameHeader| (h.first_id..h.first_id + u64::from(h.count)).contains(&id);
        self.frames.iter().find(|f| holds(&f.header)).expect("the message is there").pos
    }

    /// Messages whose claim is in a damaged frame.
    fn claimed_in_damage(&self, good: &[u8], bad: &[u8]) -> BTreeSet<u64> {
        let mut tags = BTreeSet::new();
        for f in self.frames.iter().filter(|f| !f.is_same(good, bad)) {
            let ctl = &good[f.bytes()][FRAME_HEADER_LEN..][..f.header.ctl_len as usize];
            read_ops(ctl, |op| {
                if let Op::Lease(id, _) = op {
                    tags.insert(id - 1);
                }
            })
            .unwrap();
        }
        tags
    }

    /// The first damaged frame that nothing on disk vouches for, if any: neither
    /// a later frame that says how much of the segment was on disk, nor a later
    /// segment that says that about segments.
    fn may_end_at(
        &self,
        good: &[u8],
        bad: &[u8],
        unsynced: &BTreeSet<usize>,
    ) -> Option<(u64, u64)> {
        let on_disk = |f: &LogFrame| {
            let bytes = f.bytes();
            let mut sectors =
                (bytes.start / SECTOR..bytes.end.div_ceil(SECTOR)).chain([f.base / SECTOR]);
            !sectors.any(|n| unsynced.contains(&n))
        };
        let witnesses: Vec<&LogFrame> =
            self.frames.iter().filter(|f| f.is_same(good, bad) && on_disk(f)).collect();
        let vouches = |w: &LogFrame, (seq, off): (u64, u64)| {
            let synced = u64::from(w.header.synced);
            w.pos.0 == seq && synced > off
                || w.pos.0 > seq && (synced > 0 || w.segment.check_from > seq)
        };
        let mut damaged = self.frames.iter().filter(|f| !f.is_same(good, bad)).map(|f| f.pos);
        damaged.find(|pos| !witnesses.iter().any(|w| vouches(w, *pos)))
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    /// 400 random histories of each kind, or as many as `PROPTEST_CASES` says.
    fn cases() -> u32 {
        std::env::var("PROPTEST_CASES").ok().and_then(|n| n.parse().ok()).unwrap_or(400)
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: cases(), ..ProptestConfig::default() })]

        #[test]
        fn random_histories_survive_crashes(seed: u64) {
            // Most are short, because there is more variety in many short ones.
            let steps = if seed.is_multiple_of(16) { 1000 } else { 120 };
            run_history(Choices::Random(seed | 1, steps), seed);
        }

        /// As the fuzzer does it. There each history has as many choices as
        /// bytes, and all after them are 0.
        #[test]
        fn histories_from_bytes_survive_crashes(bytes in prop::collection::vec(any::<u8>(), 0..600)) {
            run_history(Choices::Bytes(&bytes), 1);
        }
    }

    fn open(file: &SimFile, exclusive: bool) -> Result<Core<SimFile>> {
        open_with(&file.open_again(), &options().exclusive(exclusive))
    }

    fn contents(core: &Core<SimFile>) -> Vec<Vec<u8>> {
        let mut found = Vec::new();
        core.with(|e| e.for_each(|m| found.push(m.to_vec()))).unwrap();
        found
    }

    #[test]
    fn after_a_failed_sync_nothing_is_promised_until_the_queue_is_reopened() {
        let file = SimFile::default();
        let core = open(&file, false).unwrap();
        core.push(NewMessage::new(b"kept"), Durability::Full).unwrap();
        file.disk.lock().unwrap().fail_sync = Some(0);
        let failed = core.push(NewMessage::new(b"unsure"), Durability::Full);
        assert!(matches!(failed, Err(Error::SyncFailed)));
        // The kernel reports such an error once. A second try would "work".
        file.disk.lock().unwrap().fail_sync = None;
        let again = core.push(NewMessage::new(b"refused"), Durability::Os);
        assert!(matches!(again, Err(Error::SyncFailed)));
        assert!(matches!(core.sync(), Err(Error::SyncFailed)));

        let core = open(&file.power_loss(|_| 0), false).unwrap();
        assert_eq!(contents(&core), [b"kept"]);
    }

    /// The kernel takes pages for clean after it failed to write them, so they look
    /// fine until they are read from the disk again.
    #[test]
    fn reopening_after_a_failed_sync_makes_the_log_whole_again() {
        let file = SimFile::default();
        let core = open(&file, false).unwrap();
        core.push(NewMessage::new(&[1; 3000]), Durability::Full).unwrap();
        file.disk.lock().unwrap().fail_sync = Some(0);
        // Starts the second segment.
        assert!(core.push(NewMessage::new(&[2; 1000]), Durability::Full).is_err());
        file.disk.lock().unwrap().fail_sync = None;
        let core = open(&file, false).unwrap();
        core.push(NewMessage::new(&[3; 1000]), Durability::Full).unwrap();
        let core = open(&file.power_loss(|_| 0), false).unwrap();
        let left: Vec<u8> = contents(&core).iter().map(|m| m[0]).collect();
        assert_eq!(left, [1, 2, 3]);
    }

    /// A producer that tries again after an error must not end up with two copies.
    #[test]
    fn a_push_that_fails_for_lack_of_space_leaves_nothing_behind() {
        let mut failures = 0;
        for room in 0..1200 {
            let file = SimFile::default();
            let core = open(&file, false).unwrap();
            core.push(NewMessage::new(b"before"), Durability::Os).unwrap();
            let len = file.len().unwrap() as usize;
            file.disk.lock().unwrap().max_len = Some(len + room);
            // Ends in zeros, so that the file can end before the message does.
            let failed = core.push(NewMessage::new(&[0; 700]), Durability::Os).is_err();
            file.disk.lock().unwrap().max_len = None;
            assert_eq!(contents(&core).len(), if failed { 1 } else { 2 }, "room for {room} bytes");
            assert_eq!(contents(&open(&file.kill(), false).unwrap()), contents(&core));
            failures += usize::from(failed);
        }
        assert!((700..1000).contains(&failures));
    }

    /// The start of the first segment reaches the disk and the superblock
    /// doesn't, twice in a row: once with each of two random file ids.
    #[test]
    #[ignore = "known bug: the file can never be opened again"]
    fn losing_power_twice_while_creating_a_file_leaves_a_usable_one() {
        let mut file = SimFile::default();
        for kept in [8, 0] {
            // Dies just before the sync.
            file.die_at(1, 0);
            open(&file, false).unwrap();
            let versions: Vec<usize> = file
                .disk
                .lock()
                .unwrap()
                .corpse
                .as_ref()
                .unwrap()
                .versions
                .keys()
                .copied()
                .collect();
            let mut sectors = versions.into_iter();
            // Of the sectors, only this one is written.
            file = file
                .corpse()
                .unwrap()
                .power_loss(|n| if sectors.next() == Some(kept) { n - 1 } else { 0 });
        }
        open(&file, false).unwrap();
    }

    fn push(core: &Core<SimFile>, len: usize, fill: u8, level: Durability) {
        core.push(NewMessage::new(&vec![fill; len]), level).unwrap();
    }

    /// A file whose first segment was cut off by power loss, with a frame of the
    /// lost part still there. Message 1 ends at offset 512. After it came three
    /// messages, of which only the last, at offset 1024, reached the disk.
    fn with_a_leftover() -> SimFile {
        let file = SimFile::default();
        let core = open(&file, false).unwrap();
        push(&core, 312, 1, Durability::Full);
        for len in [16, 384, 16] {
            push(&core, len, 0xDD, Durability::Os);
        }
        let mut sector = 0;
        file.power_loss(|n| {
            sector += 1;
            if sector == 1 { 0 } else { n - 1 }
        })
    }

    /// First bytes of all messages that are left, and how many errors came up.
    fn drain(core: &Core<SimFile>) -> (Vec<u8>, usize) {
        let (mut got, mut errors) = (Vec::new(), 0);
        while core.with(|e| Ok(e.len())).unwrap() > 0 {
            if core.take(1, None, Durability::Os, |m| got.push(m[0])).is_err() {
                errors += 1;
                core.with(|e| e.skip_damaged()).unwrap();
            }
        }
        (got, errors)
    }

    /// One damaged sector holds the last message of the segment and its END. When
    /// that is skipped, reading goes on with the first frame that looks good. That
    /// is one from before the power loss.
    #[test]
    #[ignore = "known bug: a message that a crash undid is delivered, a good one is not"]
    fn skipping_damage_does_not_bring_back_what_was_cut_off() {
        let file = with_a_leftover();
        let core = open(&file, false).unwrap();
        push(&core, 16, 2, Durability::Full);
        // Goes to the next segment.
        push(&core, 3500, 3, Durability::Full);
        push(&core, 16, 4, Durability::Full);
        file.rot(9, Rot::Zeros);
        assert_eq!(drain(&open(&file, false).unwrap()), (vec![1, 3, 4], 1));
    }

    /// A lost write in the middle of a large message brings back the old frame in
    /// its place. Recovery takes that for the next one after the damage, sees that
    /// its id is too low, and ends the log there.
    #[test]
    #[ignore = "known bug: everything after the damage is gone without an error"]
    fn an_old_frame_in_the_middle_of_damage_does_not_end_the_log() {
        let file = with_a_leftover();
        let core = open(&file, false).unwrap();
        let small = Batch::encode([(0, 0, &[2][..]); 5].into_iter(), false).unwrap();
        core.push_batch(small, Durability::Full).unwrap();
        push(&core, 900, 3, Durability::Full);
        push(&core, 16, 4, Durability::Full);
        push(&core, 16, 5, Durability::Full);
        file.rot(10, Rot::Stale);
        let (got, errors) = drain(&open(&file, false).unwrap());
        assert_eq!((got, errors), (vec![1, 2, 2, 2, 2, 2, 4, 5], 1));
    }

    /// A file with one segment and no messages, whose checksums are all right.
    /// Its first frame says where the cursor is. More may follow, with any flags
    /// and control section.
    fn crafted(cursor: Cursor, more: &[(u16, Vec<u8>)]) -> SimFile {
        let mut content = vec![0; 8192];
        let uuid = 7;
        let sb = Superblock { segment_size: 4096, uuid };
        content[..SUPERBLOCK_LEN].copy_from_slice(&sb.encode());
        let header =
            SegmentHeader { seq: 1, slot: 0, slots: 1, check_from: 1, link: 0, first_id: 1 };
        let segment = &mut content[DATA_START as usize..];
        segment[..SEGMENT_HEADER_LEN].copy_from_slice(&header.encode(uuid));
        let key = header.key(uuid);
        let (mut off, mut prev) = (SEGMENT_HEADER_LEN, key);
        let mut frames = vec![(FLAG_SNAPSHOT, Vec::new())];
        put_cursor(&mut frames[0].1, &cursor);
        frames.extend_from_slice(more);
        for (flags, ctl) in frames {
            let header = FrameHeader {
                crc: 0,
                prev,
                salt: 0,
                synced: 0,
                body_len: ctl.len() as u32,
                ctl_len: ctl.len() as u32,
                first_id: 1,
                count: 0,
                body_crc: crc32fast::hash(&ctl),
                time_ms: 0,
                flags,
            };
            segment[off + FRAME_HEADER_LEN..][..ctl.len()].copy_from_slice(&ctl);
            prev = header.encode_into(&mut segment[off..], Place { segment: key, off: off as u64 });
            off += header.frame_len() as usize;
        }
        SimFile::with_content(content)
    }

    #[test]
    #[ignore = "known bug: the number of messages overflows"]
    fn a_crafted_cursor_does_no_harm() {
        let file = crafted(Cursor { id: 9, ..START }, &[]);
        if let Ok(core) = open(&file, false) {
            assert_eq!(core.with(|e| e.stats()).unwrap().ready, 0);
        }
    }

    /// Opening makes a list of all slots up to the one that an END names, so it
    /// takes memory and time in proportion. Up to 100 GB with a higher number.
    #[test]
    #[ignore = "known bug: takes as much memory as a crafted file says"]
    fn a_crafted_segment_number_does_no_harm() {
        let mut end = Vec::new();
        put_next(&mut end, &Next { seq: 2, slot: 100_000, slots: 1 });
        let file = crafted(START, &[(FLAG_END, end)]);
        if let Ok(core) = open(&file, false) {
            let stats = core.with(|e| e.stats()).unwrap();
            assert!(stats.reusable <= stats.file_size, "{stats:?}");
        }
    }

    /// The cursor of a new queue.
    const START: Cursor = Cursor { seg: 1, frame: 144, rec: 0, id: 1 };

    #[test]
    fn a_control_section_that_makes_no_sense_is_an_error() {
        let mut next = Vec::new();
        put_next(&mut next, &Next { seq: 2, slot: 1, slots: 1 });
        // Not an operation, an END without a NEXT, and a NEXT without an END.
        for frame in [(0, vec![99]), (FLAG_END, vec![]), (0, next)] {
            let result = open(&crafted(START, &[frame]), false).map(drop);
            assert!(matches!(result, Err(Error::Corrupt { what: "control section", .. })));
        }
        open(&crafted(START, &[(0, vec![])]), false).unwrap();
    }

    /// A handle knows that a message is on disk. The message is damaged, and then
    /// something makes the handle read the log again. Now that ends earlier, so
    /// what the handle knew about the disk is wrong.
    #[test]
    fn a_push_is_synced_even_if_the_log_has_become_shorter() {
        let file = SimFile::default();
        let core = open(&file, false).unwrap();
        push(&core, 100, 1, Durability::Full);
        push(&core, 1000, 2, Durability::Full);
        file.rot(9, Rot::Zeros);
        file.disk.lock().unwrap().fail_write = Some((0, 0));
        assert!(core.push(NewMessage::new(b"fails"), Durability::Os).is_err());
        push(&core, 200, 3, Durability::Full);
        let (got, _) = drain(&open(&file.power_loss(|_| 0), false).unwrap());
        assert_eq!(got, [1, 3]);
    }

    /// The last message is damaged. A handle opened after that takes it for the
    /// end of the log and goes on there. The first one saw the message when it was
    /// good, and goes on behind it. So they write over each other.
    #[test]
    #[ignore = "known bug: a synced push is gone without an error"]
    fn handles_agree_where_the_log_ends_after_damage() {
        let file = SimFile::default();
        let core = open(&file, false).unwrap();
        push(&core, 100, 1, Durability::Full);
        push(&core, 1000, 2, Durability::Full);
        file.rot(9, Rot::Zeros);
        let other = open(&file, false).unwrap();
        push(&core, 200, 3, Durability::Full);
        push(&other, 1500, 4, Durability::Full);
        let (got, errors) = drain(&open(&file, false).unwrap());
        assert!(got.contains(&3) && got.contains(&4), "{got:?} with {errors} errors");
    }

    /// A sync waits for the threads that shared the last one, but not for long:
    /// they may be done.
    #[test]
    fn threads_that_stop_do_not_hold_up_the_others() {
        let core = &open(&SimFile::default(), false).unwrap();
        let start = std::time::Instant::now();
        std::thread::scope(|s| {
            for n in 0..8 {
                s.spawn(move || {
                    for _ in 0..100 * n {
                        // The others hold the engine or the file at times.
                        let push = || core.push(NewMessage::new(b"x"), Durability::Full);
                        while matches!(push(), Err(Error::Busy)) {}
                    }
                });
            }
        });
        assert_eq!(core.with(|e| Ok(e.len())).unwrap(), 2800);
        assert!(start.elapsed() < Duration::from_secs(30));
    }
}
