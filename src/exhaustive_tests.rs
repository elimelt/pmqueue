//! Where `crash_tests` picks at random, this goes through everything, for a small
//! number of operations: every sequence of them, with a crash at every write and
//! sync, and every mix of old and new sectors that a power cut can leave.

use std::collections::HashSet;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::time::Duration;

use crate::crash_tests::State;
use crate::engine::{Batch, Receipt};
use crate::message::NewMessage;
use crate::queue::{Core, Durability, Options};
use crate::sim::{SimFile, env};

use Durability::{Full, Os};

/// One path through a tree of decisions. `next` moves on to the path after it.
#[derive(Default)]
struct Path {
    taken: Vec<(usize, usize)>,
    at: usize,
}

impl Path {
    fn choose(&mut self, n: usize) -> usize {
        if self.at == self.taken.len() {
            self.taken.push((0, n));
        }
        let (choice, of) = self.taken[self.at];
        assert_eq!(of, n, "a run must depend on nothing but its decisions");
        self.at += 1;
        choice
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.choose(from.len())]
    }

    fn next(&mut self) -> bool {
        self.taken.truncate(self.at);
        self.at = 0;
        while let Some((choice, n)) = self.taken.pop() {
            if choice + 1 < n {
                self.taken.push((choice + 1, n));
                return true;
            }
        }
        false
    }
}

#[derive(Clone, Copy, Debug)]
enum Op {
    /// A message of so many bytes. Two large ones fill a segment.
    Push(usize, Durability),
    Pop(Durability),
    Claim,
    /// Of the message that was claimed first.
    Ack(Durability),
    Shrink,
}

const SMALL: usize = 24;
const LARGE: usize = 1700;

const OPS: [Op; 9] = [
    Op::Push(SMALL, Os),
    Op::Push(SMALL, Full),
    Op::Push(LARGE, Os),
    Op::Push(LARGE, Full),
    Op::Pop(Os),
    Op::Pop(Full),
    Op::Claim,
    Op::Ack(Os),
    Op::Shrink,
];

struct Run<'a> {
    path: &'a mut Path,
    file: SimFile,
    cores: Vec<Core<SimFile>>,
    now: State,
    /// What the queue was before, back to when all was synced for the last time.
    past: Vec<State>,
    held: Vec<Receipt>,
    /// Whether to crash again while the file is opened.
    twice: bool,
    seen: &'a mut Seen,
}

#[derive(Default)]
struct Seen {
    hasher: RandomState,
    checked: HashSet<u64>,
    runs: u64,
    crashes: u64,
    /// Power cuts for which there were too many mixes to go through all.
    sampled: u64,
}

fn open(file: &SimFile) -> Core<SimFile> {
    file.disk.lock().unwrap().locked = false;
    let options = Options::new().segment_size(4096).busy_timeout(Duration::ZERO);
    Core::open(file.open_again(), &options, || Ok(())).unwrap()
}

fn payload(tag: u64, len: usize) -> Vec<u8> {
    let mut p = tag.to_le_bytes().to_vec();
    p.resize(8 + len, tag as u8);
    p
}

impl Run<'_> {
    /// Does `op` through one of the handles. Returns `false` if there is nothing to
    /// do.
    fn act(&mut self, op: Op) -> bool {
        let n = if self.cores.len() > 1 { self.path.choose(self.cores.len()) } else { 0 };
        let core = &self.cores[n];
        let fresh = self.now.messages.iter().find(|(_, n)| **n == 0).map(|(tag, _)| *tag);
        let before = self.now.clone();
        let level = match op {
            Op::Push(len, level) => {
                let tag = self.now.next_tag;
                core.push(NewMessage::new(&payload(tag, len)), level).unwrap();
                self.now.messages.insert(tag, 0);
                self.now.next_tag += 1;
                level
            }
            Op::Pop(level) => {
                let Some(tag) = fresh else { return false };
                let mut got = None;
                core.take(1, None, level, |m| got = Some(m.id())).unwrap();
                assert_eq!(got, Some(tag + 1));
                self.now.messages.remove(&tag);
                level
            }
            Op::Claim => {
                let Some(tag) = fresh else { return false };
                let queue = core.with(|e| Ok(e.uuid())).unwrap();
                let mut got = None;
                core.take(1, Some(1 << 40), Os, |m| got = Some(m.id())).unwrap();
                assert_eq!(got, Some(tag + 1));
                self.now.messages.insert(tag, 1);
                self.held.push(Receipt { queue, id: tag + 1, attempt: 1 });
                Os
            }
            Op::Ack(level) => {
                if self.held.is_empty() {
                    return false;
                }
                let receipt = self.held.remove(0);
                assert_eq!(core.ack(&[receipt], level).unwrap(), 1);
                self.now.messages.remove(&(receipt.id - 1));
                level
            }
            Op::Shrink => {
                core.with(|e| e.shrink()).unwrap();
                Full
            }
        };
        self.past.push(before);
        if level == Full {
            self.past.clear();
        }
        true
    }

    /// The power goes. All mixes of the sectors that weren't synced, or if there
    /// are too many, those where only one is old or only one is new.
    fn power_loss(&mut self, file: &SimFile, limit: usize) -> SimFile {
        let versions: Vec<usize> =
            file.disk.lock().unwrap().versions.values().map(|v| v.len() + 1).collect();
        let mixes = versions.iter().try_fold(1usize, |n, v| n.checked_mul(*v));
        if mixes.is_some_and(|n| n <= limit) {
            return file.power_loss(|n| self.path.choose(n));
        }
        self.seen.sampled += 1;
        let odd = self.path.choose(2 * versions.len() + 2);
        let (odd, base) = (odd / 2, odd % 2);
        let mut at = 0;
        file.power_loss(|n| {
            at += 1;
            if (at - 1 == odd) == (base == 0) { n - 1 } else { 0 }
        })
    }

    /// Opens what a crash has left, and checks that the queue is in one of the
    /// states that it may be in.
    fn check(&mut self, file: &SimFile, allowed: &[State]) {
        self.seen.crashes += 1;
        let mut hasher = self.seen.hasher.build_hasher();
        {
            let disk = file.disk.lock().unwrap();
            hasher.write(&disk.current);
            hasher.write(&disk.durable);
        }
        // Nothing else can be on it that matters.
        hasher.write(format!("{allowed:?}").as_bytes());
        if !self.seen.checked.insert(hasher.finish()) {
            return;
        }
        let core = open(file);
        let found = State::of(&core).unwrap();
        assert!(allowed.contains(&found), "{found:?} is none of {allowed:?}");
        // The queue goes on from there, and nothing old comes up again.
        let tag = found.next_tag;
        let two = [payload(tag, SMALL), payload(tag + 1, LARGE)];
        let batch = Batch::encode(two.iter().map(|p| (0, 0, &p[..])), false).unwrap();
        core.push_batch(batch, Full).unwrap();
        let mut then = found;
        then.messages.extend([(tag, 0), (tag + 1, 0)]);
        then.next_tag += 2;
        assert_eq!(State::of(&core).unwrap(), then);
        for old in [true, false] {
            let file = file.power_loss(|n| if old { 0 } else { n - 1 });
            assert_eq!(State::of(&open(&file)).unwrap(), then, "after another crash");
        }
    }
}

/// What a history starts with.
#[derive(Clone, Copy, Debug)]
enum Start {
    New,
    /// Some segments, all but the last of them free.
    Used,
    /// Two full segments. One more delivery, and the first of them is free.
    Crowded,
}

fn file_for(start: Start) -> (SimFile, State) {
    let (pushes, pops) = match start {
        Start::New => return Default::default(),
        Start::Used => (13, 12),
        Start::Crowded => (4, 1),
    };
    let file = SimFile::default();
    let core = open(&file);
    for tag in 0..pushes {
        core.push(NewMessage::new(&payload(tag, LARGE)), Os).unwrap();
    }
    core.take(pops, None, Full, |_| {}).unwrap();
    let now = State::of(&core).unwrap();
    (file, now)
}

/// Goes through all histories of up to `depth` operations.
fn explore(depth: usize, handles: usize, start: Start, twice: bool, seen: &mut Seen) {
    let mut path = Path::default();
    loop {
        env::seed(1);
        let (file, now) = file_for(start);
        let cores = (0..handles).map(|_| open(&file)).collect();
        let held = Vec::new();
        let past = Vec::new();
        let mut run = Run { path: &mut path, file, cores, now, past, held, twice, seen };
        history(&mut run, depth);
        seen.runs += 1;
        if !path.next() {
            break;
        }
    }
}

fn history(run: &mut Run<'_>, depth: usize) {
    for _ in 1..depth {
        let op = run.path.pick(&OPS);
        if !run.act(op) {
            return;
        }
    }
    // Shorter histories have been seen already, so the crash comes now.
    let op = run.path.pick(&OPS);
    let (before, past) = (run.now.clone(), run.past.clone());
    let at = run.path.choose(1 + STEPS);
    if at > 0 {
        // Nothing of the write is done, or a part of it. All of it is the same as
        // nothing of the next one.
        run.file.die_at(at - 1, run.path.pick(&[0, 60, 700]));
    }
    if !run.act(op) {
        return;
    }
    let (mut file, mut allowed, past) = if at == 0 {
        (run.file.kill(), vec![run.now.clone()], run.past.clone())
    } else {
        let Some(corpse) = run.file.corpse() else { return };
        assert!(at < STEPS, "an operation takes more steps than are tried");
        (corpse, vec![run.now.clone(), before], past)
    };
    let mut power = run.path.choose(2) == 1;
    if power {
        file = run.power_loss(&file, if run.twice { 32 } else { MIXES });
    }
    // It may crash again while it is opened.
    let again = if run.twice { run.path.choose(5) } else { 0 };
    if again > 0 {
        file = file.kill();
        file.die_at(again - 1, run.path.pick(&[0, 60]));
        open(&file);
        let Some(corpse) = file.corpse() else { return };
        file = corpse;
        if run.path.choose(2) == 1 {
            power = true;
            file = run.power_loss(&file, 16);
        }
    }
    if power {
        allowed.extend(past);
    }
    run.check(&file.kill(), &allowed);
}

/// Writes, syncs and truncations that one operation can take, and one more.
const STEPS: usize = 12;
/// If a power cut can leave more mixes of sectors than this, it's a selection.
const MIXES: usize = 512;

fn report(name: &str, seen: &Seen) {
    println!(
        "{name}: {} histories, {} crashes, {} different, {} from a selection",
        seen.runs,
        seen.crashes,
        seen.checked.len(),
        seen.sampled
    );
}

/// Up to how many operations to go. Each more takes several times as long, and
/// without optimizations it's slow already.
fn depth(usual: usize) -> usize {
    let more = std::env::var("MORE_OPERATIONS").map_or(0, |n| n.parse().unwrap());
    more + if cfg!(debug_assertions) && usual > 1 { usual - 1 } else { usual }
}

#[test]
fn every_short_history_survives_every_crash() {
    let mut seen = Seen::default();
    for depth in 1..=depth(2) {
        explore(depth, 1, Start::New, false, &mut seen);
    }
    report("new file", &seen);
}

/// Here new segments go to slots that have been used before.
#[test]
fn every_short_history_survives_every_crash_when_space_is_reused() {
    let mut seen = Seen::default();
    for start in [Start::Used, Start::Crowded] {
        for depth in 1..=depth(2) {
            explore(depth, 1, start, false, &mut seen);
        }
    }
    report("used file", &seen);
}

#[test]
fn every_short_history_of_two_handles_survives_every_crash() {
    let mut seen = Seen::default();
    for depth in 1..=depth(2) {
        explore(depth, 2, Start::New, false, &mut seen);
    }
    report("two handles", &seen);
}

#[test]
fn every_short_history_survives_two_crashes() {
    let mut seen = Seen::default();
    let starts = [Start::New, Start::Crowded, Start::Used];
    for start in starts.into_iter().take(if cfg!(debug_assertions) { 1 } else { 3 }) {
        for depth in 1..=depth(1) {
            explore(depth, 1, start, true, &mut seen);
        }
    }
    report("two crashes", &seen);
}
