//! What the fuzz targets call. Each function runs one test on bytes that the
//! fuzzer chose, and panics if something is wrong. Time and randomness are
//! simulated, so the same bytes always do the same.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use crate::crash_tests::{Choices, Ledger, run_history};
use crate::engine::{Batch, Receipt};
use crate::format::*;
use crate::proofs;
use crate::queue::Core;
use crate::sim::{SimFile, env};
use crate::{Delivery, Durability, Error, Message, NewMessage, Options, Queue, Result, legacy};

/// Histories with crashes and failures on a simulated disk, as in the crash
/// tests, which say what is checked.
pub fn crashes(data: &[u8]) {
    run_history(Choices::Bytes(data), 1);
}

/// Kind and payload of messages by id.
type Sent = BTreeMap<u64, (u32, Vec<u8>)>;

/// Damages a valid file and then uses it as if nothing was wrong.
///
/// Whatever is in the file, nothing may panic, hang or take much memory. Unless
/// the checksums were made to fit the damage, only messages that were pushed may
/// come out, unchanged and with the right id.
pub fn open(data: &[u8]) {
    let mut rng = Choices::Bytes(data);
    env::seed(1);
    let mut sent = Sent::new();
    let mut content = build(&mut rng, &mut sent);

    // Made to fit, the checksums let the fuzzer get at what is behind them.
    // Then it may write what it likes. Otherwise it must not be able to forge
    // one, so it can choose only the place and the kind of the damage.
    let reseals = rng.below(2) == 1;
    for _ in 0..1 + rng.below(if reseals { 8 } else { 3 }) {
        edit(&mut content, &mut rng, reseals);
    }
    if reseals {
        reseal(&mut content);
    }

    let options = Options::new()
        .busy_timeout(Duration::ZERO)
        .exclusive(rng.below(2) == 1)
        .durability(Durability::Os);
    let mut file = SimFile::with_content(content);
    let check = |m: Message| {
        let known = sent.get(&m.id).is_some_and(|(kind, p)| (*kind, &p[..]) == (m.kind, &m[..]));
        assert!(reseals || known, "{m:?} was never pushed");
    };
    // The bytes run out at some time, and all that is left is 0.
    for _ in 0..3 {
        let Ok(core) = Core::open(file.clone(), &options, || Ok(())) else { return };
        let mut held = Vec::new();
        for _ in 0..rng.below(16) {
            use_somehow(&core, &mut rng, &mut held, &check);
        }
        env::jump(1 << 40);
        // Bounded, because a file can claim to have any number of messages.
        for _ in 0..50 {
            let mut empty = true;
            let result = core.take(20, None, Durability::Os, |m| {
                check(m);
                empty = false;
            });
            if result.is_err() {
                let _ = core.with(|e| e.skip_damaged());
            } else if empty {
                break;
            }
        }
        // New messages must not be mistaken for those that are damaged.
        if !reseals && core.push(NewMessage::new(b"new"), Durability::Os).is_ok() {
            return;
        }
        file = file.kill();
    }
}

/// Makes a queue with a few messages in different states.
fn build(rng: &mut Choices, sent: &mut Sent) -> Vec<u8> {
    let file = SimFile::default();
    let segment = rng.pick(&[4096, 8192]);
    let core = Core::open(file.clone(), &Options::new().segment_size(segment), || Ok(())).unwrap();
    let mut held = Vec::new();
    for _ in 0..rng.below(32) {
        let step = rng.below(16);
        let amount = rng.below(256);
        match step {
            0..5 => {
                let len = if amount < 200 { amount } else { (amount - 199) * 50 };
                let message = (amount as u32, vec![sent.len() as u8; len]);
                let new = NewMessage::new(&message.1).kind(message.0);
                sent.insert(core.push(new, Durability::Os).unwrap(), message);
            }
            5..7 => {
                let messages = vec![(7, vec![sent.len() as u8; amount]); amount % 8];
                let batch = messages.iter().map(|(kind, p)| (*kind, 1000, &p[..]));
                let batch = Batch::encode(batch, step == 5).unwrap();
                let ids = core.push_batch(batch, Durability::Os).unwrap();
                sent.extend(ids.zip(messages));
            }
            7..9 => core.take(1 + amount % 8, None, Durability::Os, drop).unwrap(),
            9..13 => {
                let queue = core.with(|e| Ok(e.uuid())).unwrap();
                core.take(1 + amount % 8, Some(1 << (amount % 32)), Durability::Os, |m| {
                    held.push(Receipt { queue, id: m.id(), attempt: m.attempts() });
                })
                .unwrap();
            }
            13 if !held.is_empty() => {
                let receipt = held.swap_remove(amount % held.len());
                core.ack(&[receipt], Durability::Os).unwrap();
            }
            14 => core.sync().unwrap(),
            _ => env::jump(1 << (amount % 32)),
        }
    }
    file.disk.lock().unwrap().current.clone()
}

/// Changes the file in one place. With `freely`, to any bytes.
fn edit(content: &mut Vec<u8>, rng: &mut Choices, freely: bool) {
    if content.is_empty() {
        return;
    }
    // Most of the interest is at the start of segments.
    let block = rng.below(content.len().div_ceil(4096)) * 4096;
    let at = (block + rng.below(4096)).min(content.len());
    let len = rng.pick(&[1, 2, 4, 8, 48, 64, 512, 4096]).min(content.len() - at);
    let other = rng.below(content.len().div_ceil(64)) * 64;
    match rng.below(8) {
        0 => content.truncate(at),
        1 => content[at..at + len].fill(0),
        2 => content[at..at + len].fill(0xFF),
        3 => {
            let len = len.min(content.len() - other);
            content.copy_within(other..other + len, at);
        }
        4 => {
            // Moves everything after it.
            let piece = content[at..at + len].to_vec();
            content.splice(at..at, piece);
        }
        5 => drop(content.drain(at..at + len)),
        _ if freely => {
            content[at..at + len.min(8)].iter_mut().for_each(|b| *b = rng.below(256) as u8)
        }
        kind => content[at..at + len].iter_mut().take(1).for_each(|b| *b ^= 1 << kind),
    }
}

/// Makes all checksums and links right that can be found by following the
/// format, whatever else the fields say.
fn reseal(content: &mut [u8]) {
    fn put(b: &mut [u8], at: usize, v: u32) {
        b[at..at + 4].copy_from_slice(&v.to_le_bytes());
    }
    fn get(b: &[u8], at: usize) -> u32 {
        u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
    }
    if content.len() < DATA_START as usize {
        return;
    }
    let crc = crc32fast::hash(&content[..60]);
    put(content, 60, crc);
    let Ok(sb) = Superblock::decode(content.first_chunk().unwrap()) else { return };
    let size = sb.segment_size as usize;
    let starts =
        (DATA_START as usize..content.len().saturating_sub(SEGMENT_HEADER_LEN)).step_by(size);
    let mut starts: Vec<usize> = starts.filter(|at| &content[at + 4..at + 8] == b"SEGM").collect();
    // The link of a segment is the checksum of the END before it.
    starts.sort_by_key(|at| content[at + 16..at + 24].iter().rev().copied().collect::<Vec<_>>());
    let mut link = 0;
    for start in starts {
        put(content, start + 40, link);
        let crc = crc32fast::hash(&content[start + 4..start + SEGMENT_HEADER_LEN]);
        put(content, start, crc);
        let slot = get(content, start + 24);
        let Some(header) = SegmentHeader::decode(&content[start..], sb.uuid, slot) else {
            continue;
        };
        let segment = &mut content[start..];
        let key = header.key(sb.uuid);
        let (mut off, mut prev) = (SEGMENT_HEADER_LEN, key);
        while let Some(frame) = segment.get_mut(off..).filter(|f| f.len() >= FRAME_HEADER_LEN) {
            if frame[..FRAME_HEADER_LEN].iter().all(|&b| b == 0) {
                break;
            }
            let body_len = get(frame, 16) as usize;
            if let Some(body) = frame[FRAME_HEADER_LEN..].get(..body_len) {
                let crc = crc32fast::hash(body);
                put(frame, 36, crc);
            }
            put(frame, 4, prev);
            let mut b = [0; 12 + FRAME_HEADER_LEN - 4];
            put(&mut b, 0, key);
            b[4..12].copy_from_slice(&(off as u64).to_le_bytes());
            b[12..].copy_from_slice(&frame[4..FRAME_HEADER_LEN]);
            prev = crc32fast::hash(&b).max(1);
            put(frame, 0, prev);
            off += (FRAME_HEADER_LEN + body_len).next_multiple_of(ALIGN);
        }
        link = prev;
    }
}

/// One operation. It may fail.
fn use_somehow(
    core: &Core<SimFile>,
    rng: &mut Choices,
    held: &mut Vec<Receipt>,
    check: &impl Fn(Message),
) {
    let max = 1 + rng.below(8);
    match rng.below(10) {
        0 => drop(core.take(max, None, Durability::Os, check)),
        1 | 2 => {
            let queue = core.with(|e| Ok(e.uuid())).unwrap_or(0);
            let lease = 1 << rng.below(32);
            let _ = core.take(max, Some(lease), Durability::Os, |m| {
                held.push(Receipt { queue, id: m.id(), attempt: m.attempts() });
                check(m);
            });
        }
        3 => drop(core.ack(held, Durability::Full)),
        4 => {
            for r in &*held {
                let _ = core.set_deadline(r, Duration::from_millis(5));
            }
        }
        5 => drop(core.with(|e| e.for_each(check))),
        6 => drop(core.with(|e| e.skip_damaged())),
        7 => drop(core.with(|e| e.shrink())),
        8 => drop(core.with(|e| e.stats())),
        _ => env::jump(1 << rng.below(32)),
    }
}

/// Raw bytes for every decoder, and for the import of old files.
pub fn decode(data: &[u8]) {
    let Some((&which, data)) = data.split_first() else { return };
    let mut b = [0; 128];
    let len = data.len().min(b.len());
    b[..len].copy_from_slice(&data[..len]);
    let u32_at = |at: usize| u32::from_le_bytes(b[at..at + 4].try_into().unwrap());
    let u64_at = |at: usize| u64::from_le_bytes(b[at..at + 8].try_into().unwrap());
    let header = FrameHeader {
        crc: u32_at(0),
        prev: u32_at(4),
        salt: u32_at(8),
        synced: u32_at(12),
        body_len: u32_at(16),
        ctl_len: u32_at(20),
        first_id: u64_at(24),
        count: u32_at(32),
        body_crc: u32_at(36),
        time_ms: u64_at(40),
        flags: u16::from_le_bytes([b[48], b[49]]),
    };
    let place = Place { segment: u32_at(52), off: u64_at(56) };
    match which % 8 {
        0 => {
            proofs::superblock_from_anything(b.first_chunk().unwrap());
            proofs::superblock_round_trip(Superblock { segment_size: u32_at(0), uuid: u64_at(4) });
        }
        1 => {
            proofs::segment_header_from_anything(data, u64_at(64), u32_at(72));
            let h = SegmentHeader {
                seq: u64_at(0),
                slot: u32_at(8),
                slots: u32_at(12),
                check_from: u64_at(16),
                link: u32_at(24),
                first_id: u64_at(28),
            };
            proofs::segment_header_round_trip(h, u64_at(36), u64_at(44), u32_at(52));
        }
        2 => {
            proofs::frame_header_from_anything(data, place);
            proofs::frame_header_round_trip(header, place);
            proofs::frame_len_is_enough(header);
        }
        3 => proofs::ops_from_anything(data),
        4 => {
            let (a, b, c) = (header.first_id, header.time_ms, place.off);
            let (d, e) = (header.prev, header.salt);
            let op = match header.crc % 5 {
                0 => Op::Cursor(Cursor { seg: a, frame: b, rec: d, id: c }),
                1 => Op::Lease(a, Lease { seg: b, frame: c, rec: d, attempts: e, deadline_ms: b }),
                2 => Op::Ack(a),
                3 => Op::Next(Next { seq: a, slot: d, slots: e }),
                _ => Op::Taken(d),
            };
            proofs::op_round_trip(op, header.count as usize % 64);
        }
        5 => {
            let section = data.get(64..).unwrap_or(&[]);
            proofs::record_from_anything(section, u32_at(60) as usize, &header);
            proofs::record_round_trip(header.prev, header.first_id, section, 3, &header);
        }
        _ => {
            let (old, new) = (temp_file("old"), temp_file("new"));
            std::fs::write(&old, data).unwrap();
            let queue = fast().open(&new).unwrap();
            let result = legacy::import(&old, &queue);
            let mut bytes = 0;
            let mut messages = 0;
            while let Some(m) = queue.pop().unwrap() {
                bytes += m.len() + 24;
                messages += 1;
            }
            assert!(bytes <= data.len(), "more came out than was in the file");
            assert!(result.is_err() || result.is_ok_and(|n| n == messages));
        }
    }
}

/// A name for a file in memory that doesn't exist.
fn temp_file(name: &str) -> PathBuf {
    let shm = PathBuf::from("/dev/shm");
    let dir = if shm.is_dir() { shm } else { std::env::temp_dir() };
    let path = dir.join(format!("pmqueue-fuzz-{}-{name}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

fn fast() -> Options {
    Options::new().durability(Durability::Os).ack_durability(Durability::Os)
}

/// Calls the public API through one or several handles and compares what comes
/// back with a simple model: ids, order, contents, attempts, times, counts. The
/// clock is simulated, so leases run out. Nothing goes wrong here, but the size
/// may be limited.
pub fn model(data: &[u8]) {
    let mut rng = Choices::Bytes(data);
    env::seed(1);
    let path = temp_file("model");
    let segment = rng.pick(&[4096, 8192, 65536, 1 << 20]);
    let exclusive = rng.below(4) == 3;
    let limit = rng.pick(&[0, 0, 4, 20]);
    let mut options =
        fast().segment_size(segment).exclusive(exclusive).busy_timeout(Duration::ZERO);
    let max_size = 4096 + limit * u64::from(segment);
    if limit > 0 {
        options = options.max_size(max_size);
    }
    let count = if exclusive { 1 } else { 1 + rng.below(3) };
    let queues = (0..count).map(|_| options.open(&path).unwrap()).collect();
    let mut m = Model {
        rng,
        options,
        path,
        exclusive,
        segment: segment.into(),
        max_size: if limit > 0 { max_size } else { u64::MAX },
        queues,
        book: Ledger::default(),
        sent: BTreeMap::new(),
        jobs: Vec::new(),
        receipts: Vec::new(),
        most_leased: 0,
    };
    while m.rng.next_step() {
        m.step();
        m.check();
    }
    m.jobs.clear();
    let _ = std::fs::remove_file(&m.path);
}

struct Expected {
    kind: u32,
    payload: Vec<u8>,
    /// Between these times.
    pushed: (u64, u64),
}

struct Model<'a> {
    rng: Choices<'a>,
    options: Options,
    path: PathBuf,
    exclusive: bool,
    segment: u64,
    max_size: u64,
    queues: Vec<Queue>,
    book: Ledger,
    /// By id.
    sent: BTreeMap<u64, Expected>,
    jobs: Vec<Delivery>,
    receipts: Vec<Receipt>,
    /// The most leases that there have been.
    most_leased: u64,
}

impl Model<'_> {
    fn new_message(&mut self) -> (u32, Vec<u8>) {
        let len = self.rng.pick(&[0, 1, 10, 100, 1000, 5000, 100_000, 300]);
        let fill = self.rng.below(256);
        (fill as u32, (0..len + fill % 8).map(|i| (fill + i) as u8).collect())
    }

    fn is_valid(&self, r: &Receipt) -> bool {
        self.book.now.messages.get(&(r.id - 1)) == Some(&r.attempt)
    }

    fn got(&mut self, messages: &[Message], lease: Option<u64>, start: u64, wanted: usize) {
        self.book.deliver(messages, lease, (start, env::clock()), wanted);
        for m in messages {
            let want = &self.sent[&m.id()];
            assert!((m.kind(), m.payload()) == (want.kind, &want.payload[..]), "{m:?} is another");
            let at =
                m.pushed_at().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() as u64;
            assert!((want.pushed.0..=want.pushed.1).contains(&at));
        }
    }

    fn step(&mut self) {
        let queue = self.queues[self.rng.below(self.queues.len())].clone();
        let max = 1 + self.rng.below(8);
        let lease = self.rng.pick(&[1 << 30, 0, 5, 1000]);
        let time = Duration::from_millis(lease);
        let start = env::clock();
        match self.rng.below(24) {
            step @ 0..6 => {
                let count = if step < 4 { 1 } else { self.rng.below(20) };
                let messages: Vec<_> = (0..count).map(|_| self.new_message()).collect();
                let mut new = messages.iter().map(|(kind, p)| NewMessage::new(p).kind(*kind));
                let before = queue.stats().unwrap().file_size;
                let next = self.book.now.next_tag + 1;
                let ids = if step < 4 {
                    queue.push(new.next().unwrap()).map(|id| id..id + 1)
                } else {
                    queue.push_batch(new)
                };
                let after = queue.stats().unwrap().file_size;
                // An acknowledgement may have started a segment beyond the limit,
                // and one of several slots if there were many leases.
                let slots = (2 * (600 + 48 * self.most_leased)).div_ceil(self.segment);
                let started = 4096
                    + (before - 4096).next_multiple_of(self.segment)
                    + (slots - 1) * self.segment;
                let limit = started.max(self.max_size);
                assert!(after <= limit, "a push made the file too large: {before} to {after}");
                match ids {
                    Ok(ids) => assert_eq!(ids, next..next + count as u64),
                    Err(Error::Full) if self.max_size < u64::MAX => return,
                    Err(e) => panic!("{e}"),
                }
                self.book.push(count);
                let pushed = (start, env::clock());
                let expected =
                    messages.into_iter().map(|(kind, payload)| Expected { kind, payload, pushed });
                self.sent.extend((next..).zip(expected));
            }
            6..9 => {
                let messages = queue.pop_batch(max).unwrap();
                self.got(&messages, None, start, max);
            }
            9 => {
                let message = queue.pop().unwrap();
                self.got(message.as_slice(), None, start, 1);
            }
            10..14 => {
                let jobs = queue.claim_batch(max, time).unwrap();
                let messages: Vec<Message> = jobs.iter().map(|job| (**job).clone()).collect();
                self.got(&messages, Some(lease), start, max);
                self.jobs.extend(jobs);
            }
            14 => {
                let job = queue.claim_timeout(time, Duration::ZERO).unwrap();
                let message = job.as_ref().map(|job| (**job).clone());
                self.got(message.as_slice(), Some(lease), start, 1);
                self.receipts.extend(job.map(|job| job.into_parts().1));
            }
            15 | 16 if !self.jobs.is_empty() => {
                let job = self.jobs.swap_remove(self.rng.below(self.jobs.len()));
                let (r, valid) = (job.receipt(), self.is_valid(&job.receipt()));
                Self::settle(valid, job.ack());
                assert!(matches!(job.ack(), Err(Error::LeaseLost)), "acknowledged twice");
                if valid {
                    self.book.remove([r.id - 1]);
                }
            }
            17 => {
                // With one that isn't valid, or twice the same.
                self.receipts.extend(self.receipts.first().copied());
                let mut valid: Vec<u64> =
                    self.receipts.iter().filter(|r| self.is_valid(r)).map(|r| r.id - 1).collect();
                valid.sort();
                valid.dedup();
                assert_eq!(queue.ack_receipts(&self.receipts).unwrap(), valid.len());
                self.book.remove(valid);
                self.receipts.clear();
            }
            18 | 19 if !self.jobs.is_empty() => {
                let n = self.rng.below(self.jobs.len());
                let r = self.jobs[n].receipt();
                let valid = self.is_valid(&r);
                let how = self.rng.below(3);
                match how {
                    0 => Self::settle(valid, self.jobs[n].extend(time)),
                    1 => Self::settle(valid, self.jobs.swap_remove(n).release(time)),
                    // Gives it back at once.
                    _ => drop(self.jobs.swap_remove(n)),
                }
                let ms = if how == 2 { 0 } else { lease };
                if valid {
                    self.book.lend(r.id - 1, r.attempt, (start + ms, env::clock() + ms));
                }
            }
            20 => env::jump(self.rng.pick(&[1, 5, 1000, 1 << 31, -1, -1000])),
            21 => {
                let n = self.rng.below(self.queues.len());
                if !self.exclusive {
                    self.queues[n] = self.options.open(&self.path).unwrap();
                }
            }
            22 => queue.shrink().unwrap(),
            _ => {
                assert_eq!(queue.skip_damaged().unwrap(), 0);
                assert_eq!(queue.verify().unwrap(), self.book.now.messages.len() as u64);
            }
        }
    }

    fn settle(valid: bool, result: Result<()>) {
        match result {
            Ok(()) => assert!(valid, "not the latest delivery"),
            Err(Error::LeaseLost) => assert!(!valid, "the latest delivery"),
            Err(e) => panic!("{e}"),
        }
    }

    fn check(&mut self) {
        let queue = &self.queues[self.rng.below(self.queues.len())];
        let stats = queue.stats().unwrap();
        let all = self.book.now.messages.len() as u64;
        let leased = self.book.ends.len() as u64;
        self.most_leased = self.most_leased.max(leased);
        assert_eq!((stats.ready, stats.in_flight), (all - leased, leased));
        assert_eq!(queue.len().unwrap(), all);
        assert_eq!(stats.file_size, std::fs::metadata(&self.path).unwrap().len());
        if self.queues.len() == 1 && self.jobs.is_empty() {
            // Another handle may have made the file shorter meanwhile.
            assert!(stats.reusable <= stats.file_size + self.segment);
        }
        self.book.all_synced();
    }
}
