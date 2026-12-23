//! What the micro-benchmarks call: the engine over a file in memory, and the
//! codec. Payloads go in and come out as they do in [`Queue`](crate::Queue).

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::engine::{Batch, Receipt};
use crate::error::Result;
use crate::format::{FRAME_HEADER_LEN, FrameHeader, Lease, Op, Place, put_leases, read_ops};
use crate::message::{Message, NewMessage};
use crate::queue::{Core, Durability, Options};
use crate::storage::Storage;

const LEASE_MS: u64 = 3_600_000;

/// A file in memory whose syncs do nothing. Clones are the same file.
#[derive(Clone, Default)]
pub struct MemFile {
    data: Arc<Mutex<Vec<u8>>>,
    locked: Arc<AtomicBool>,
}

impl MemFile {
    fn data(&self) -> MutexGuard<'_, Vec<u8>> {
        self.data.lock().expect("nothing panics with this lock")
    }

    /// Another file with the same contents, not locked by anybody.
    pub fn copy(&self) -> MemFile {
        MemFile { data: Arc::new(Mutex::new(self.data().clone())), ..MemFile::default() }
    }

    pub fn size(&self) -> usize {
        self.data().len()
    }
}

impl Storage for MemFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let data = self.data();
        let rest = data.get(offset as usize..).unwrap_or(&[]);
        let n = buf.len().min(rest.len());
        buf[..n].copy_from_slice(&rest[..n]);
        Ok(n)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        let mut data = self.data();
        let end = offset as usize + buf.len();
        if data.len() < end {
            data.resize(end, 0);
        }
        data[offset as usize..end].copy_from_slice(buf);
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.size() as u64)
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        self.data().truncate(len as usize);
        Ok(())
    }

    fn try_lock(&self) -> io::Result<bool> {
        Ok(!self.locked.swap(true, Ordering::Acquire))
    }

    fn unlock(&self) -> io::Result<()> {
        self.locked.store(false, Ordering::Release);
        Ok(())
    }
}

/// A queue in a [`MemFile`], with one durability level for everything but
/// claims, which are never synced.
pub struct MemQueue {
    core: Core<MemFile>,
    uuid: u64,
    level: Durability,
}

impl MemQueue {
    pub fn open(file: &MemFile, exclusive: bool, level: Durability) -> Result<Self> {
        let core = Core::open(file.clone(), &Options::new().exclusive(exclusive), || Ok(()))?;
        let uuid = core.with(|e| Ok(e.uuid()))?;
        Ok(MemQueue { core, uuid, level })
    }

    pub fn push(&self, payload: &[u8]) -> Result<u64> {
        self.core.push(NewMessage::new(payload), self.level)
    }

    pub fn push_batch(&self, payloads: &[Vec<u8>]) -> Result<u64> {
        Ok(self.core.push_batch(encode_batch(payloads)?.0, self.level)?.end)
    }

    pub fn pop(&self) -> Result<Option<Message>> {
        let mut found = None;
        self.core.take(1, None, self.level, |m| found = Some(m))?;
        Ok(found)
    }

    pub fn pop_batch(&self, max: usize) -> Result<Vec<Message>> {
        let mut found = Vec::new();
        self.core.take(max, None, self.level, |m| found.push(m))?;
        Ok(found)
    }

    pub fn claim_batch(&self, max: usize) -> Result<Vec<(Message, Receipt)>> {
        let mut found = Vec::new();
        self.core.take(max, Some(LEASE_MS), Durability::Os, |m| {
            let receipt = Receipt { queue: self.uuid, id: m.id(), attempt: m.attempts() };
            found.push((m, receipt));
        })?;
        Ok(found)
    }

    pub fn ack(&self, receipts: &[Receipt]) -> Result<usize> {
        self.core.ack(receipts, self.level)
    }

    /// Also makes this handle follow what others have written.
    pub fn len(&self) -> Result<u64> {
        self.core.with(|e| Ok(e.len()))
    }

    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }
}

/// An encoded batch that nobody can look into.
pub struct EncodedBatch(Batch);

pub fn encode_batch(payloads: &[Vec<u8>]) -> Result<EncodedBatch> {
    Batch::encode(payloads.iter().map(|p| (0, 0, &p[..])), false).map(EncodedBatch)
}

pub const HEADER_LEN: usize = FRAME_HEADER_LEN;

const PLACE: Place = Place { segment: 77, off: 640 };

/// Encodes the header of a frame with one message and returns its checksum.
pub fn encode_header(out: &mut [u8; HEADER_LEN], first_id: u64) -> u32 {
    let h = FrameHeader {
        crc: 0,
        prev: 1,
        salt: 2,
        synced: 640,
        body_len: 1032,
        ctl_len: 0,
        first_id,
        count: 1,
        body_crc: 3,
        time_ms: 1_800_000_000_000,
        flags: 0,
    };
    h.encode_into(out, PLACE)
}

/// Decodes a header from [`encode_header`] and returns its first id.
pub fn decode_header(b: &[u8; HEADER_LEN]) -> Option<u64> {
    FrameHeader::decode(b, PLACE).map(|h| h.first_id)
}

/// A control section that leases `n` messages.
pub fn encode_leases(n: u64) -> Vec<u8> {
    let lease = Lease { seg: 1, frame: 640, rec: 0, attempts: 1, deadline_ms: LEASE_MS };
    let leases: Vec<(u64, Lease)> = (0..n).map(|i| (i, lease)).collect();
    let mut out = Vec::new();
    put_leases(&mut out, leases.iter().map(|(id, l)| (*id, l)));
    out
}

/// Decodes a control section and adds up what is in it.
pub fn read_leases(ctl: &[u8]) -> Option<u64> {
    let mut sum = 0;
    read_ops(ctl, |op| {
        if let Op::Lease(id, lease) = op {
            sum += id + lease.frame + lease.deadline_ms;
        }
    })?;
    Some(sum)
}
