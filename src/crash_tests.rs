//! Runs the queue through random histories on a simulated disk; see `sim`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use proptest::prelude::*;

use crate::engine::{Batch, Receipt};
use crate::message::NewMessage;
use crate::queue::{Core, Durability, Options};
use crate::sim::{SimFile, env};
use crate::storage::Storage;

fn options() -> Options {
    Options::new().segment_size(4096).busy_timeout(Duration::ZERO)
}

fn open(file: &SimFile, exclusive: bool) -> crate::Result<Core<SimFile>> {
    file.disk.lock().unwrap().locked = false;
    Core::open(file.clone(), &options().exclusive(exclusive), || Ok(()))
}

/// A small generator so that a test case is one number.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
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

/// What the test knows about each message it tried to push.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Fate {
    /// Pushed with `Os`, not synced since: may vanish.
    Loose,
    /// On disk for certain.
    Safe,
}

/// What must hold whatever survives a crash.
#[derive(Default, Clone)]
struct Ledger {
    /// Waiting or leased messages, in push order.
    live: BTreeMap<u64, Fate>,
    /// Removed, but maybe not on disk: may come back.
    loose_gone: BTreeSet<u64>,
    next_tag: u64,
}

impl Ledger {
    fn all_synced(&mut self) {
        self.live.values_mut().for_each(|f| *f = Fate::Safe);
        self.loose_gone.clear();
    }

    /// Empties `core` and checks what comes out against the ledger, then makes
    /// the ledger match.
    fn check_after_crash(&mut self, core: &Core<SimFile>, power: bool) {
        let mut seen = BTreeSet::new();
        let mut last_id = 0;
        let mut messages = Vec::new();
        core.with(|e| e.for_each(|m| messages.push(m))).unwrap();
        for m in &messages {
            let tag = tag_of(m);
            assert!(m.id() > last_id, "ids out of order");
            assert_eq!(m.id(), tag + 1, "message changed its id");
            last_id = m.id();
            assert!(seen.insert(tag));
            assert!(
                self.live.contains_key(&tag) || (power && self.loose_gone.contains(&tag)),
                "message {tag} was gone for good and came back"
            );
        }
        let newest = core.with(|e| Ok(e.next_id())).unwrap() - 1;
        for (tag, fate) in &self.live {
            if !seen.contains(tag) {
                assert!(power && *fate == Fate::Loose, "message {tag} ({fate:?}) was lost");
                assert!(*tag >= newest, "message {tag} vanished, but later ones did not");
            }
        }
        if power {
            self.loose_gone.clear();
            self.live = seen.into_iter().map(|t| (t, Fate::Safe)).collect();
        }
        self.next_tag = newest;
    }
}

impl Ledger {
    /// The same after a crash in the middle of an operation that would have led
    /// from `self` to `after`. Makes the ledger match what is there.
    fn check_after_dying(&mut self, after: &Ledger, core: &Core<SimFile>, power: bool) {
        let mut seen = BTreeSet::new();
        for p in contents(core) {
            let tag = tag_of(&p);
            assert!(seen.insert(tag), "message {tag} is there twice");
            let known = self.live.contains_key(&tag) || after.live.contains_key(&tag);
            assert!(known || (power && self.loose_gone.contains(&tag)), "message {tag} came back");
        }
        let newest = core.with(|e| Ok(e.next_id())).unwrap() - 1;
        for (tag, fate) in self.live.iter().filter(|(t, _)| after.live.contains_key(t)) {
            if !seen.contains(tag) {
                assert!(power && *fate == Fate::Loose, "message {tag} ({fate:?}) was lost");
                assert!(*tag >= newest, "message {tag} vanished, but later ones did not");
            }
        }
        if power {
            self.loose_gone.clear();
            self.live = seen.into_iter().map(|t| (t, Fate::Safe)).collect();
        } else {
            let before: BTreeSet<u64> = self.live.keys().copied().collect();
            let done: BTreeSet<u64> = after.live.keys().copied().collect();
            assert!(seen == before || seen == done, "half an operation");
            self.loose_gone.extend(before.union(&done).filter(|t| !seen.contains(t)));
            let fate = |t| self.live.get(&t).copied().unwrap_or(Fate::Loose);
            self.live = seen.into_iter().map(|t| (t, fate(t))).collect();
        }
        self.next_tag = newest;
    }
}

/// What the next process finds after a crash, or after several, because it may
/// die while recovering. Returns whether the power went, too.
fn crash(rng: &mut Rng, mut file: SimFile, exclusive: bool) -> (SimFile, bool) {
    let mut any_power = false;
    loop {
        let power = rng.below(2) == 0;
        any_power |= power;
        file = if power { file.power_loss(|n| rng.below(n)) } else { file.kill() };
        if rng.below(3) > 0 {
            return (file, any_power);
        }
        file.die_at(rng.below(4), rng.below(100_000));
        open(&file, exclusive).unwrap();
        file = file.corpse().unwrap_or(file);
    }
}

/// One random history of operations and crashes.
fn run_history(seed: u64, steps: usize, exclusive: bool) {
    let mut rng = Rng(seed | 1);
    env::seed(seed);
    let mut file = SimFile::default();
    // Without the exclusive lock, several handles take turns, as if they were
    // in different processes, and each has to notice what the others did.
    let handles = if exclusive { 1 } else { 3 };
    let open_all = |file: &SimFile| -> Vec<Core<SimFile>> {
        (0..handles).map(|_| open(file, exclusive).unwrap()).collect()
    };
    let mut cores = open_all(&file);
    let mut book = Ledger::default();
    let mut held: Vec<Receipt> = Vec::new();
    let mut current: BTreeMap<u64, u32> = BTreeMap::new();
    let level = |rng: &mut Rng| if rng.below(3) == 0 { Durability::Full } else { Durability::Os };

    for _ in 0..steps {
        let op = rng.below(100);
        let core = &cores[rng.below(handles)];
        let before = book.clone();
        if op < 92 && rng.below(5) == 0 {
            file.die_at(rng.below(5), rng.below(100_000));
        }
        match op {
            0..30 => {
                let level = level(&mut rng);
                let p = payload(book.next_tag, rng.below(700));
                core.push(NewMessage::new(&p), level).unwrap();
                book.live.insert(book.next_tag, Fate::Loose);
                book.next_tag += 1;
                if level == Durability::Full {
                    book.all_synced();
                }
            }
            30..45 => {
                let level = level(&mut rng);
                let n = rng.below(12);
                // Now and then a batch that needs several slots.
                let size = if rng.below(6) == 0 { 3000 } else { 200 };
                let batch: Vec<Vec<u8>> =
                    (0..n).map(|i| payload(book.next_tag + i as u64, rng.below(size))).collect();
                let encoded = Batch::encode(batch.iter().map(|p| (0, 0, &p[..])), false).unwrap();
                core.push_batch(encoded, level).unwrap();
                for _ in 0..n {
                    book.live.insert(book.next_tag, Fate::Loose);
                    book.next_tag += 1;
                }
                if level == Durability::Full && n > 0 {
                    book.all_synced();
                }
            }
            45..65 => {
                let level = level(&mut rng);
                let mut got = Vec::new();
                core.take(1 + rng.below(8), None, level, |m| got.push(tag_of(&m))).unwrap();
                for tag in &got {
                    assert!(book.live.remove(tag).is_some(), "delivered {tag} twice");
                    current.remove(&(tag + 1));
                    book.loose_gone.insert(*tag);
                }
                if level == Durability::Full && !got.is_empty() {
                    book.all_synced();
                }
            }
            65..78 => {
                let uuid = core.with(|e| Ok(e.uuid())).unwrap();
                let lease = if rng.below(4) == 0 { 0 } else { 1 << 30 };
                core.take(1 + rng.below(6), Some(lease), Durability::Os, |m| {
                    assert!(book.live.contains_key(&tag_of(&m)));
                    current.insert(m.id(), m.attempts());
                    held.push(Receipt { queue: uuid, id: m.id(), attempt: m.attempts() });
                })
                .unwrap();
            }
            78..88 => {
                let level = level(&mut rng);
                let n = rng.below(held.len() + 1);
                let some: Vec<Receipt> =
                    (0..n).map(|_| held.swap_remove(rng.below(held.len()))).collect();
                // Only the latest delivery of a message can acknowledge it.
                let valid: Vec<u64> = some
                    .iter()
                    .filter(|r| current.get(&r.id) == Some(&r.attempt))
                    .map(|r| r.id)
                    .collect();
                let acked = core.ack(&some, level).unwrap();
                assert_eq!(acked, valid.len());
                for id in valid {
                    current.remove(&id);
                    assert!(book.live.remove(&(id - 1)).is_some());
                    book.loose_gone.insert(id - 1);
                }
                if level == Durability::Full && acked > 0 {
                    book.all_synced();
                }
            }
            88..90 => {
                core.sync().unwrap();
                book.all_synced();
            }
            90..92 => {
                core.with(|e| e.shrink()).unwrap();
                book.all_synced();
            }
            92..95 => {
                // A full disk, somewhere in a push.
                let len = file.len().unwrap() as usize;
                file.disk.lock().unwrap().max_len = Some(len + rng.below(900));
                let p = payload(book.next_tag, 400);
                let result = core.push(NewMessage::new(&p), level(&mut rng));
                file.disk.lock().unwrap().max_len = None;
                let landed = core.with(|e| Ok(e.next_id())).unwrap() == book.next_tag + 2;
                assert!(landed || result.is_err());
                if landed {
                    book.live.insert(book.next_tag, Fate::Loose);
                    book.next_tag += 1;
                } else {
                    // Zeros after the end of the file can complete the frame.
                    book.loose_gone.insert(book.next_tag);
                }
            }
            95 if !exclusive => {
                let n = rng.below(handles);
                cores[n] = open(&file, exclusive).unwrap();
            }
            _ => {
                let (left, power) = crash(&mut rng, file.kill(), exclusive);
                file = left;
                cores = open_all(&file);
                held.clear();
                current.clear();
                book.check_after_crash(&cores[0], power);
            }
        }
        if let Some(corpse) = file.corpse() {
            let (left, power) = crash(&mut rng, corpse, exclusive);
            file = left;
            cores = open_all(&file);
            held.clear();
            current.clear();
            let after = std::mem::replace(&mut book, before);
            book.check_after_dying(&after, &cores[0], power);
        }
        let expect = book.live.len() as u64;
        let core = &cores[rng.below(handles)];
        assert_eq!(core.with(|e| Ok(e.len())).unwrap(), expect);
    }
    let file = file.kill();
    book.check_after_crash(&open(&file, exclusive).unwrap(), false);
}

/// 1,500 random histories, or as many as `PROPTEST_CASES` says.
fn cases() -> u32 {
    std::env::var("PROPTEST_CASES").ok().and_then(|n| n.parse().ok()).unwrap_or(1500)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: cases(), ..ProptestConfig::default() })]

    #[test]
    fn random_histories_survive_crashes(seed: u64, exclusive: bool) {
        run_history(seed, 120, exclusive);
    }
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
    file.disk.lock().unwrap().fail_sync = true;
    let failed = core.push(NewMessage::new(b"unsure"), Durability::Full);
    assert!(matches!(failed, Err(crate::Error::SyncFailed)));
    // The kernel reports such an error once. A second try would "work".
    file.disk.lock().unwrap().fail_sync = false;
    let again = core.push(NewMessage::new(b"refused"), Durability::Os);
    assert!(matches!(again, Err(crate::Error::SyncFailed)));
    assert!(matches!(core.sync(), Err(crate::Error::SyncFailed)));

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
    file.disk.lock().unwrap().fail_sync = true;
    // Starts the second segment.
    assert!(core.push(NewMessage::new(&[2; 1000]), Durability::Full).is_err());
    file.disk.lock().unwrap().fail_sync = false;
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
