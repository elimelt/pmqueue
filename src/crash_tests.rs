//! Runs the queue on a simulated disk that, at a crash, keeps everything that
//! was synced and an arbitrary part of what wasn't: any sector of any unsynced
//! write may be there, in any of its versions, or missing.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use proptest::prelude::*;

use crate::engine::{Batch, Receipt};
use crate::message::NewMessage;
use crate::queue::{Core, Durability, Options};
use crate::storage::Storage;

const SECTOR: usize = 512;

/// A clock and a random number generator that `run_history` seeds.
pub(crate) mod env {
    use std::cell::Cell;

    thread_local! {
        static STATE: Cell<(u64, u64)> = const { Cell::new((1, 1)) };
    }

    pub(super) fn seed(seed: u64) {
        STATE.set((1_000_000, seed | 1));
    }

    pub(crate) fn random() -> u64 {
        let (now, mut x) = STATE.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        STATE.set((now, x));
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    pub(crate) fn now_ms() -> u64 {
        let step = u64::from(random() >> 62 == 0);
        let (now, x) = STATE.get();
        STATE.set((now + step, x));
        now + step
    }
}

#[derive(Default)]
struct Disk {
    /// What a sync has made permanent.
    durable: Vec<u8>,
    /// What reads see: the page cache.
    current: Vec<u8>,
    /// Older contents of sectors written since the last sync, oldest first.
    versions: BTreeMap<usize, Vec<Vec<u8>>>,
    locked: bool,
    /// The disk is full once the file is this long.
    max_len: Option<usize>,
    fail_sync: bool,
    /// Die at the n-th write, sync or truncation from now: keep a copy of the
    /// disk as it was then, with the write done up to some byte.
    die_at: Option<(usize, usize)>,
    corpse: Option<Box<Disk>>,
}

impl Disk {
    fn image(&self) -> Disk {
        Disk {
            durable: self.durable.clone(),
            current: self.current.clone(),
            versions: self.versions.clone(),
            ..Disk::default()
        }
    }

    fn write(&mut self, buf: &[u8], offset: usize) {
        let end = offset + buf.len();
        if self.current.len() < end {
            self.current.resize(end, 0);
        }
        for n in offset / SECTOR..end.div_ceil(SECTOR) {
            let old = sector(&self.current, n);
            self.versions.entry(n).or_default().push(old);
        }
        self.current[offset..end].copy_from_slice(buf);
    }

    /// Counts down to `die_at`; `write` is what is being written, if anything.
    fn step(&mut self, write: Option<(&[u8], usize)>) {
        let Some((n, part)) = self.die_at else { return };
        self.die_at = n.checked_sub(1).map(|n| (n, part));
        if n == 0 {
            let mut corpse = self.image();
            if let Some((buf, offset)) = write {
                corpse.write(&buf[..part % (buf.len() + 1)], offset);
            }
            self.corpse = Some(Box::new(corpse));
        }
    }
}

#[derive(Clone, Default)]
struct SimFile {
    disk: Arc<Mutex<Disk>>,
}

fn sector(data: &[u8], n: usize) -> Vec<u8> {
    let mut s: Vec<u8> = data.iter().skip(n * SECTOR).take(SECTOR).copied().collect();
    s.resize(SECTOR, 0);
    s
}

impl Storage for SimFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let d = self.disk.lock().unwrap();
        let from = (offset as usize).min(d.current.len());
        let n = buf.len().min(d.current.len() - from);
        buf[..n].copy_from_slice(&d.current[from..from + n]);
        Ok(n)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        let mut d = self.disk.lock().unwrap();
        assert!(d.locked, "write without the file lock");
        let offset = offset as usize;
        d.step(Some((buf, offset)));
        let mut buf = buf;
        let mut full = false;
        if let Some(max) = d.max_len {
            full = offset + buf.len() > max;
            buf = &buf[..buf.len().min(max.saturating_sub(offset))];
        }
        d.write(buf, offset);
        if full { Err(io::ErrorKind::StorageFull.into()) } else { Ok(()) }
    }

    fn sync(&self) -> io::Result<()> {
        let mut d = self.disk.lock().unwrap();
        d.step(None);
        // As Linux does it, the pages count as clean after a failed sync too.
        let written = std::mem::take(&mut d.versions);
        if d.fail_sync {
            return Err(io::Error::other("sync failed"));
        }
        let len = d.current.len();
        d.durable.resize(len, 0);
        for n in written.into_keys().filter(|n| n * SECTOR < len) {
            let range = n * SECTOR..((n + 1) * SECTOR).min(len);
            let data = d.current[range.clone()].to_vec();
            d.durable[range].copy_from_slice(&data);
        }
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.disk.lock().unwrap().current.len() as u64)
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        let mut d = self.disk.lock().unwrap();
        assert!(d.locked);
        d.step(None);
        for n in len as usize / SECTOR..d.current.len().div_ceil(SECTOR) {
            let old = sector(&d.current, n);
            d.versions.entry(n).or_default().push(old);
        }
        d.current.truncate(len as usize);
        Ok(())
    }

    fn try_lock(&self) -> io::Result<bool> {
        let mut d = self.disk.lock().unwrap();
        Ok(!std::mem::replace(&mut d.locked, true))
    }

    fn unlock(&self) -> io::Result<()> {
        self.disk.lock().unwrap().locked = false;
        Ok(())
    }
}

impl SimFile {
    /// The process dies: the page cache survives.
    fn kill(&self) -> SimFile {
        let image = self.disk.lock().unwrap().image();
        SimFile { disk: Arc::new(Mutex::new(image)) }
    }

    /// Makes the process die in the middle of what comes next, at a write, sync
    /// or truncation. Work goes on here; `corpse` has the disk as it was then.
    fn die_at(&self, step: usize, part: usize) {
        let mut d = self.disk.lock().unwrap();
        d.die_at = Some((step, part));
        d.corpse = None;
    }

    /// `None` if it got to its end first.
    fn corpse(&self) -> Option<SimFile> {
        let mut d = self.disk.lock().unwrap();
        d.die_at = None;
        d.corpse.take().map(|c| SimFile { disk: Arc::new(Mutex::new(*c)) })
    }

    /// The power goes: each unsynced sector ends up in some version it had.
    fn power_loss(&self, mut pick: impl FnMut(usize) -> usize) -> SimFile {
        let d = self.disk.lock().unwrap();
        let mut image = d.durable.clone();
        for (&n, versions) in &d.versions {
            let choice = pick(versions.len() + 1);
            let data = match versions.get(choice) {
                Some(old) => old.clone(),
                None => sector(&d.current, n),
            };
            // Extending writes only show up if they grow the file.
            if choice == 0 && n * SECTOR >= image.len() {
                continue;
            }
            let end = (n + 1) * SECTOR;
            if image.len() < end {
                image.resize(end, 0);
            }
            image[n * SECTOR..end].copy_from_slice(&data);
        }
        let disk = Disk { durable: image.clone(), current: image, ..Disk::default() };
        SimFile { disk: Arc::new(Mutex::new(disk)) }
    }
}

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
