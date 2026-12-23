//! A disk in memory that, at a crash, keeps everything that was synced and an
//! arbitrary part of what wasn't: any sector of any unsynced write may be there,
//! in any of its versions, or missing. Also a clock and a random number
//! generator that tests control.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex};

use crate::storage::Storage;

pub(crate) const SECTOR: usize = 512;

/// A clock and a random number generator that tests seed.
pub(crate) mod env {
    use std::cell::Cell;

    thread_local! {
        static STATE: Cell<(u64, u64)> = const { Cell::new((1, 1)) };
    }

    pub(crate) fn seed(seed: u64) {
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
    pub(crate) fail_sync: bool,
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
                corpse.write(&buf[..part % (buf.len() + 1)], offset);
            }
            self.corpse = Some(Box::new(corpse));
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct SimFile {
    pub(crate) disk: Arc<Mutex<Disk>>,
}

pub(crate) fn sector(data: &[u8], n: usize) -> Vec<u8> {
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
    pub(crate) fn kill(&self) -> SimFile {
        let image = self.disk.lock().unwrap().image();
        SimFile { disk: Arc::new(Mutex::new(image)) }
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
        d.corpse.take().map(|c| SimFile { disk: Arc::new(Mutex::new(*c)) })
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
        let disk = Disk { durable: image.clone(), current: image, ..Disk::default() };
        SimFile { disk: Arc::new(Mutex::new(disk)) }
    }
}
