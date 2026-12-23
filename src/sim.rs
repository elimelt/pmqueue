//! A disk in memory that, at a crash, keeps everything that was synced and an
//! arbitrary part of what wasn't: any sector of any unsynced write may be there,
//! in any of its versions, or missing. Reads, writes and syncs can be made to
//! fail, and data that was synced can be damaged. Also a clock and a random
//! number generator that tests control.

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::storage::Storage;

pub(crate) const SECTOR: usize = 512;
/// The sector that the first segment starts in.
const FIRST_SEGMENT: usize = 4096 / SECTOR;

/// A clock and a random number generator that tests seed.
pub(crate) mod env {
    use std::cell::Cell;

    thread_local! {
        static STATE: Cell<(u64, u64)> = const { Cell::new((1, 1)) };
        static SKEW: Cell<i64> = const { Cell::new(0) };
    }

    pub(crate) fn seed(seed: u64) {
        STATE.set((1 << 40, seed | 1));
        SKEW.set(0);
    }

    /// Moves the clock.
    pub(crate) fn jump(ms: i64) {
        let (now, x) = STATE.get();
        STATE.set((now.saturating_add_signed(ms), x));
    }

    /// From now on, `now_ms` is this much ahead of the clock. Set before every
    /// call, this gives each handle a clock of its own.
    pub(crate) fn skew(ms: i64) {
        SKEW.set(ms);
    }

    /// What `now_ms` last said, or would say if no time passed.
    pub(crate) fn clock() -> u64 {
        STATE.get().0.saturating_add_signed(SKEW.get())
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
        clock()
    }
}

#[derive(Default)]
pub(crate) struct Disk {
    /// What a sync has made permanent.
    pub(crate) durable: Vec<u8>,
    /// What reads see: the page cache.
    pub(crate) current: Vec<u8>,
    /// Older contents of sectors written since the last sync, oldest first.
    pub(crate) versions: BTreeMap<usize, Vec<Vec<u8>>>,
    pub(crate) locked: bool,
    /// The disk is full once the file is this long.
    pub(crate) max_len: Option<usize>,
    /// After so many more reads, so many fail.
    pub(crate) fail_read: Option<(usize, usize)>,
    /// After so many more writes, one fails with only so many bytes written.
    pub(crate) fail_write: Option<(usize, usize)>,
    /// Syncs fail. Each sector that was waiting for one is on disk or not,
    /// depending on a bit of this number.
    pub(crate) fail_sync: Option<u64>,
    /// How many syncs have failed.
    sync_errors: u64,
    /// What synced sectors held before the sync that changed them last.
    replaced: BTreeMap<usize, Vec<u8>>,
    /// Die at the n-th write, sync or truncation from now: keep a copy of the
    /// disk as it was then, with the write done up to some byte.
    pub(crate) die_at: Option<(usize, usize)>,
    pub(crate) corpse: Option<Box<Disk>>,
}

impl Disk {
    pub(crate) fn image(&self) -> Disk {
        Disk {
            durable: self.durable.clone(),
            current: self.current.clone(),
            versions: self.versions.clone(),
            replaced: self.replaced.clone(),
            ..Disk::default()
        }
    }

    pub(crate) fn write(&mut self, buf: &[u8], offset: usize) {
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
    pub(crate) fn step(&mut self, write: Option<(&[u8], usize)>) {
        let Some((n, part)) = self.die_at else { return };
        self.die_at = n.checked_sub(1).map(|n| (n, part));
        if n == 0 {
            let mut corpse = self.image();
            if let Some((buf, offset)) = write {
                let mut part = part % (buf.len() + 1);
                let blank = |n| sector(&self.durable, n).iter().all(|&b| b == 0);
                if blank(0) || blank(FIRST_SEGMENT) {
                    // Creating a file relies on whole sectors. Later writes
                    // are cut off at any byte.
                    part = ((offset + part) / SECTOR * SECTOR).saturating_sub(offset);
                }
                corpse.write(&buf[..part], offset);
            }
            self.corpse = Some(Box::new(corpse));
        }
    }
}

/// An open file. Clones share what the kernel keeps for each `open`.
#[derive(Clone, Default)]
pub(crate) struct SimFile {
    pub(crate) disk: Arc<Mutex<Disk>>,
    /// How many of the disk's failed syncs this file has been told about.
    told: Arc<AtomicU64>,
}

/// Damage to a sector that was synced.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Rot {
    /// One bit is wrong.
    Flip(usize),
    /// Reads as zeros.
    Zeros,
    /// Reads as junk.
    Junk(u8),
    /// The last write to it got lost: it still holds what was there before.
    Stale,
    /// It holds what belongs in another sector, as after a write that went to
    /// the wrong place.
    CopyOf(usize),
}

fn eio() -> io::Error {
    io::Error::other("simulated I/O error")
}

pub(crate) fn sector(data: &[u8], n: usize) -> Vec<u8> {
    let mut s: Vec<u8> = data.iter().skip(n * SECTOR).take(SECTOR).copied().collect();
    s.resize(SECTOR, 0);
    s
}

impl Storage for SimFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let mut d = self.disk.lock().unwrap();
        match &mut d.fail_read {
            Some((0, 0)) | None => {}
            Some((0, n)) => {
                *n -= 1;
                return Err(eio());
            }
            Some((wait, _)) => *wait -= 1,
        }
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
        if let Some((wait, part)) = d.fail_write {
            d.fail_write = wait.checked_sub(1).map(|wait| (wait, part));
            if wait == 0 {
                d.write(&buf[..part % (buf.len() + 1)], offset);
                return Err(eio());
            }
        }
        d.write(buf, offset);
        if full { Err(io::ErrorKind::StorageFull.into()) } else { Ok(()) }
    }

    fn sync(&self) -> io::Result<()> {
        let mut d = self.disk.lock().unwrap();
        d.step(None);
        // As Linux does it, the pages count as clean after a failed sync too.
        let written = std::mem::take(&mut d.versions);
        let fails = d.fail_sync;
        let len = d.current.len();
        if fails.is_none() {
            d.durable.resize(len, 0);
        }
        for n in written.into_keys().filter(|n| n * SECTOR < len) {
            if fails.is_some_and(|bits| bits >> (n % 64) & 1 == 0) {
                continue;
            }
            let range = n * SECTOR..((n + 1) * SECTOR).min(len);
            if d.durable.len() < range.end {
                d.durable.resize(range.end, 0);
            }
            let old = sector(&d.durable, n);
            d.replaced.insert(n, old);
            let data = d.current[range.clone()].to_vec();
            d.durable[range].copy_from_slice(&data);
        }
        d.sync_errors += u64::from(fails.is_some());
        // Linux tells every open file about an error once, whoever synced.
        let news = self.told.swap(d.sync_errors, Ordering::Relaxed) != d.sync_errors;
        if news { Err(eio()) } else { Ok(()) }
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
    pub(crate) fn new(disk: Disk) -> SimFile {
        SimFile { disk: Arc::new(Mutex::new(disk)), told: Arc::default() }
    }

    /// A file with this content, all of it on disk.
    #[cfg(fuzzing)]
    pub(crate) fn with_content(content: Vec<u8>) -> SimFile {
        SimFile::new(Disk { durable: content.clone(), current: content, ..Disk::default() })
    }

    /// Opens the same file once more.
    pub(crate) fn open_again(&self) -> SimFile {
        let errors = self.disk.lock().unwrap().sync_errors;
        SimFile { disk: self.disk.clone(), told: Arc::new(AtomicU64::new(errors)) }
    }

    /// Whether the next sync will fail because one failed for somebody else.
    pub(crate) fn has_bad_news(&self) -> bool {
        self.told.load(Ordering::Relaxed) != self.disk.lock().unwrap().sync_errors
    }

    /// Ends whatever failures were asked for.
    pub(crate) fn heal(&self) {
        let mut d = self.disk.lock().unwrap();
        (d.max_len, d.fail_read, d.fail_write, d.fail_sync) = (None, None, None, None);
    }

    /// Damages sector `n`, for readers now and after any crash. Does nothing if
    /// it isn't completely on disk.
    pub(crate) fn rot(&self, n: usize, how: Rot) {
        let mut d = self.disk.lock().unwrap();
        let range = n * SECTOR..(n + 1) * SECTOR;
        if range.end > d.durable.len().min(d.current.len()) || d.versions.contains_key(&n) {
            return;
        }
        let mut data = sector(&d.durable, n);
        match how {
            Rot::Flip(bit) => data[bit / 8 % SECTOR] ^= 1 << (bit % 8),
            Rot::Zeros => data.fill(0),
            Rot::Junk(byte) => {
                data.iter_mut()
                    .enumerate()
                    .for_each(|(i, b)| *b = byte.wrapping_add((i * 7) as u8));
            }
            Rot::Stale => data = d.replaced.get(&n).cloned().unwrap_or(data),
            Rot::CopyOf(other) => data = sector(&d.durable, other),
        }
        d.durable[range.clone()].copy_from_slice(&data);
        d.current[range].copy_from_slice(&data);
    }

    /// The process dies: the page cache survives.
    pub(crate) fn kill(&self) -> SimFile {
        SimFile::new(self.disk.lock().unwrap().image())
    }

    /// Makes the process die in the middle of what comes next, at a write, sync
    /// or truncation. Work goes on here; `corpse` has the disk as it was then.
    pub(crate) fn die_at(&self, step: usize, part: usize) {
        let mut d = self.disk.lock().unwrap();
        d.die_at = Some((step, part));
        d.corpse = None;
    }

    /// `None` if it got to its end first.
    pub(crate) fn corpse(&self) -> Option<SimFile> {
        let mut d = self.disk.lock().unwrap();
        d.die_at = None;
        d.corpse.take().map(|c| SimFile::new(*c))
    }

    /// The power goes: each unsynced sector ends up in some version it had.
    pub(crate) fn power_loss(&self, mut pick: impl FnMut(usize) -> usize) -> SimFile {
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
        let replaced = d.replaced.clone();
        SimFile::new(Disk { durable: image.clone(), current: image, replaced, ..Disk::default() })
    }
}
