//! Encoding and decoding of the on-disk structures. `docs/format.md` is the
//! specification; keep the two in step. All integers are little-endian.

use crate::error::{Error, Result};

pub(crate) const MAGIC: [u8; 8] = *b"PMQUEUE\0";
pub(crate) const VERSION: u32 = 1;
/// Slot 0 starts here; the superblock has the first page to itself.
pub(crate) const DATA_START: u64 = 4096;
pub(crate) const SUPERBLOCK_LEN: usize = 64;
pub(crate) const SEGMENT_HEADER_LEN: usize = 64;
pub(crate) const FRAME_HEADER_LEN: usize = 48;
pub(crate) const RECORD_HEADER_LEN: usize = 8;
/// Frames start at multiples of this.
pub(crate) const ALIGN: usize = 8;
/// Room every segment keeps for its END frame.
pub(crate) const END_FRAME_LEN: usize = (FRAME_HEADER_LEN + NEXT_LEN).next_multiple_of(ALIGN);

const SEGMENT_MAGIC: u32 = u32::from_le_bytes(*b"SEGM");

/// First frame of a segment; its control section restates the consumer state.
pub(crate) const FLAG_SNAPSHOT: u16 = 1;
/// Last frame of a segment; its control section holds one NEXT op.
pub(crate) const FLAG_END: u16 = 2;
/// Every record carries its own timestamp after the record header.
pub(crate) const FLAG_TIMES: u16 = 4;
const KNOWN_FLAGS: u16 = FLAG_SNAPSHOT | FLAG_END | FLAG_TIMES;

const TIME_MASK: u64 = (1 << 48) - 1;

const OP_CURSOR: u8 = 1;
const OP_LEASE: u8 = 2;
const OP_ACK: u8 = 3;
const OP_NEXT: u8 = 4;
const OP_TAKEN: u8 = 5;

pub(crate) const CURSOR_LEN: usize = 29;
pub(crate) const LEASE_HEAD_LEN: usize = 5;
pub(crate) const LEASE_ENTRY_LEN: usize = 40;
const NEXT_LEN: usize = 17;
const TAKEN_LEN: usize = 5;

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn put_u32(b: &mut [u8], at: usize, v: u32) {
    b[at..at + 4].copy_from_slice(&v.to_le_bytes());
}

fn put_u64(b: &mut [u8], at: usize, v: u64) {
    b[at..at + 8].copy_from_slice(&v.to_le_bytes());
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Superblock {
    pub segment_size: u32,
    pub uuid: u64,
}

impl Superblock {
    pub fn encode(&self) -> [u8; SUPERBLOCK_LEN] {
        let mut b = [0; SUPERBLOCK_LEN];
        b[..8].copy_from_slice(&MAGIC);
        put_u32(&mut b, 8, VERSION);
        put_u32(&mut b, 12, self.segment_size);
        put_u64(&mut b, 16, self.uuid);
        let crc = crc32fast::hash(&b[..60]);
        put_u32(&mut b, 60, crc);
        b
    }

    pub fn decode(b: &[u8; SUPERBLOCK_LEN]) -> Result<Self> {
        if b[..8] != MAGIC {
            return Err(Error::NotAQueue);
        }
        // Checked before the checksum so a future layout gets a useful error.
        let version = u32_at(b, 8);
        if version != VERSION {
            return Err(Error::UnsupportedVersion(version));
        }
        let sb = Superblock { segment_size: u32_at(b, 12), uuid: u64_at(b, 16) };
        if u32_at(b, 60) != crc32fast::hash(&b[..60]) || !valid_segment_size(sb.segment_size) {
            return Err(Error::Corrupt { what: "superblock", offset: 0 });
        }
        Ok(sb)
    }
}

pub(crate) fn valid_segment_size(size: u32) -> bool {
    size.is_multiple_of(4096) && (4096..=1 << 30).contains(&size)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SegmentHeader {
    pub seq: u64,
    pub slot: u32,
    /// Number of consecutive slots this segment covers.
    pub slots: u32,
    /// Recovery that starts from this segment must replay from this one on,
    /// because later segments were not known to be on disk yet.
    pub check_from: u64,
    /// `crc` of the END frame that points here, 0 for the first segment.
    pub link: u32,
    /// Id of the first message pushed after this segment was started.
    pub first_id: u64,
}

impl SegmentHeader {
    /// A number that ties the segment's frames to it. It depends only on what
    /// the END frame before the segment says, so it outlives the header.
    pub fn key(&self, uuid: u64) -> u32 {
        let mut b = [0; 24];
        put_u64(&mut b, 0, uuid);
        put_u64(&mut b, 8, self.seq);
        put_u32(&mut b, 16, self.slot);
        put_u32(&mut b, 20, self.link);
        crc32fast::hash(&b)
    }

    pub fn encode(&self, uuid: u64) -> [u8; SEGMENT_HEADER_LEN] {
        let mut b = [0; SEGMENT_HEADER_LEN];
        put_u32(&mut b, 4, SEGMENT_MAGIC);
        put_u64(&mut b, 8, uuid);
        put_u64(&mut b, 16, self.seq);
        put_u32(&mut b, 24, self.slot);
        put_u32(&mut b, 28, self.slots);
        put_u64(&mut b, 32, self.check_from);
        put_u32(&mut b, 40, self.link);
        put_u64(&mut b, 48, self.first_id);
        let crc = crc32fast::hash(&b[4..]);
        put_u32(&mut b, 0, crc);
        b
    }

    pub fn decode(b: &[u8], uuid: u64, slot: u32) -> Option<Self> {
        if b.len() < SEGMENT_HEADER_LEN || u32_at(b, 4) != SEGMENT_MAGIC || u64_at(b, 8) != uuid {
            return None;
        }
        let crc = u32_at(b, 0);
        let h = SegmentHeader {
            seq: u64_at(b, 16),
            slot: u32_at(b, 24),
            slots: u32_at(b, 28),
            check_from: u64_at(b, 32),
            link: u32_at(b, 40),
            first_id: u64_at(b, 48),
        };
        let ok = crc == crc32fast::hash(&b[4..SEGMENT_HEADER_LEN]) && h.slot == slot && h.slots > 0;
        ok.then_some(h)
    }
}

/// Where a frame is. Its checksum covers this, so that a frame is only valid in
/// the place it was written to: not after its slot is reused, and not if a disk
/// returns one page in place of another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Place {
    /// The segment's [`key`](SegmentHeader::key).
    pub segment: u32,
    /// Offset in the segment.
    pub off: u64,
}

impl Place {
    fn checksum(&self, header: &[u8]) -> u32 {
        let mut b = [0; 12 + FRAME_HEADER_LEN - 4];
        put_u32(&mut b, 0, self.segment);
        put_u64(&mut b, 4, self.off);
        b[12..].copy_from_slice(&header[4..FRAME_HEADER_LEN]);
        // 0 is what an empty place looks like.
        crc32fast::hash(&b).max(1)
    }
}

/// The header in front of every commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FrameHeader {
    pub crc: u32,
    /// `crc` of the frame before this one, or the segment's key.
    pub prev: u32,
    /// Random per open handle, so that two different writers never produce
    /// frames with equal checksums and a stale successor never chains.
    pub salt: u32,
    /// Everything in this segment before this offset was on disk when the frame
    /// was written. A bad frame before it is damage, not an unfinished write.
    pub synced: u32,
    pub body_len: u32,
    pub ctl_len: u32,
    /// Id of the first message in the frame, or of the next one if it has none.
    pub first_id: u64,
    pub count: u32,
    pub body_crc: u32,
    /// Milliseconds since 1970, in 48 bits.
    pub time_ms: u64,
    pub flags: u16,
}

impl FrameHeader {
    /// Encodes the header in place, filling in `crc`, and returns `crc`.
    pub fn encode_into(&self, b: &mut [u8], place: Place) -> u32 {
        put_u32(b, 4, self.prev);
        put_u32(b, 8, self.salt);
        put_u32(b, 12, self.synced);
        put_u32(b, 16, self.body_len);
        put_u32(b, 20, self.ctl_len);
        put_u64(b, 24, self.first_id);
        put_u32(b, 32, self.count);
        put_u32(b, 36, self.body_crc);
        put_u64(b, 40, self.time_ms & TIME_MASK | u64::from(self.flags) << 48);
        let crc = place.checksum(b);
        put_u32(b, 0, crc);
        crc
    }

    /// Decodes a header if its own checksum holds. The body is not checked.
    pub fn decode(b: &[u8], place: Place) -> Option<Self> {
        if b.len() < FRAME_HEADER_LEN {
            return None;
        }
        let last = u64_at(b, 40);
        let h = FrameHeader {
            crc: u32_at(b, 0),
            prev: u32_at(b, 4),
            salt: u32_at(b, 8),
            synced: u32_at(b, 12),
            body_len: u32_at(b, 16),
            ctl_len: u32_at(b, 20),
            first_id: u64_at(b, 24),
            count: u32_at(b, 32),
            body_crc: u32_at(b, 36),
            time_ms: last & TIME_MASK,
            flags: (last >> 48) as u16,
        };
        // The cheap checks go first, for when this is used to search.
        let ok = h.flags & !KNOWN_FLAGS == 0
            && h.ctl_len <= h.body_len
            && h.crc != 0
            && h.crc == place.checksum(b);
        ok.then_some(h)
    }

    /// Bytes the whole frame takes in the segment.
    pub fn frame_len(&self) -> u64 {
        (FRAME_HEADER_LEN as u64 + u64::from(self.body_len)).next_multiple_of(ALIGN as u64)
    }

    pub fn body_ok(&self, body: &[u8]) -> bool {
        body.len() == self.body_len as usize && crc32fast::hash(body) == self.body_crc
    }
}

/// Where the next undelivered message is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Cursor {
    pub seg: u64,
    /// Offset of a frame in the segment.
    pub frame: u64,
    /// Offset of a record in the frame's record section.
    pub rec: u32,
    /// Id of the message there.
    pub id: u64,
}

/// A message that was delivered and is not acknowledged yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Lease {
    pub seg: u64,
    pub frame: u64,
    pub rec: u32,
    pub attempts: u32,
    pub deadline_ms: u64,
}

/// Points from an END frame to the segment that follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Next {
    pub seq: u64,
    pub slot: u32,
    pub slots: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Cursor(Cursor),
    Lease(u64, Lease),
    Ack(u64),
    Next(Next),
    /// How many messages the CURSOR in the same frame moves past.
    Taken(u32),
}

pub(crate) fn put_cursor(out: &mut Vec<u8>, c: &Cursor) {
    out.push(OP_CURSOR);
    out.extend_from_slice(&c.seg.to_le_bytes());
    out.extend_from_slice(&c.frame.to_le_bytes());
    out.extend_from_slice(&c.rec.to_le_bytes());
    out.extend_from_slice(&c.id.to_le_bytes());
}

pub(crate) fn put_taken(out: &mut Vec<u8>, count: u32) {
    out.push(OP_TAKEN);
    out.extend_from_slice(&count.to_le_bytes());
}

pub(crate) fn put_leases<'a>(
    out: &mut Vec<u8>,
    leases: impl ExactSizeIterator<Item = (u64, &'a Lease)>,
) {
    if leases.len() == 0 {
        return;
    }
    out.push(OP_LEASE);
    out.extend_from_slice(&(leases.len() as u32).to_le_bytes());
    for (id, l) in leases {
        out.extend_from_slice(&id.to_le_bytes());
        out.extend_from_slice(&l.seg.to_le_bytes());
        out.extend_from_slice(&l.frame.to_le_bytes());
        out.extend_from_slice(&l.rec.to_le_bytes());
        out.extend_from_slice(&l.attempts.to_le_bytes());
        out.extend_from_slice(&l.deadline_ms.to_le_bytes());
    }
}

pub(crate) fn put_acks(out: &mut Vec<u8>, ids: &[u64]) {
    if ids.is_empty() {
        return;
    }
    out.push(OP_ACK);
    out.extend_from_slice(&(ids.len() as u32).to_le_bytes());
    for id in ids {
        out.extend_from_slice(&id.to_le_bytes());
    }
}

pub(crate) fn put_next(out: &mut Vec<u8>, n: &Next) {
    out.push(OP_NEXT);
    out.extend_from_slice(&n.seq.to_le_bytes());
    out.extend_from_slice(&n.slot.to_le_bytes());
    out.extend_from_slice(&n.slots.to_le_bytes());
}

/// Decodes a control section, calling `f` for each op. Returns `None` if it is
/// malformed.
pub(crate) fn read_ops(mut b: &[u8], mut f: impl FnMut(Op)) -> Option<()> {
    while !b.is_empty() {
        b = read_op(b, &mut f)?;
    }
    Some(())
}

/// Decodes what one tag stands for, which can be several ops. Returns the rest.
pub(crate) fn read_op<'a>(b: &'a [u8], f: &mut impl FnMut(Op)) -> Option<&'a [u8]> {
    let (&tag, b) = b.split_first()?;
    let rest = match tag {
        OP_CURSOR => {
            let (r, rest) = b.split_at_checked(CURSOR_LEN - 1)?;
            f(Op::Cursor(Cursor {
                seg: u64_at(r, 0),
                frame: u64_at(r, 8),
                rec: u32_at(r, 16),
                id: u64_at(r, 20),
            }));
            rest
        }
        OP_LEASE => {
            let (n, b) = b.split_at_checked(4)?;
            let len = (u32_at(n, 0) as usize).checked_mul(LEASE_ENTRY_LEN)?;
            let (entries, rest) = b.split_at_checked(len)?;
            for r in entries.as_chunks::<LEASE_ENTRY_LEN>().0 {
                let lease = Lease {
                    seg: u64_at(r, 8),
                    frame: u64_at(r, 16),
                    rec: u32_at(r, 24),
                    attempts: u32_at(r, 28),
                    deadline_ms: u64_at(r, 32),
                };
                f(Op::Lease(u64_at(r, 0), lease));
            }
            rest
        }
        OP_ACK => {
            let (n, b) = b.split_at_checked(4)?;
            let (ids, rest) = b.split_at_checked((u32_at(n, 0) as usize).checked_mul(8)?)?;
            for id in ids.as_chunks::<8>().0 {
                f(Op::Ack(u64::from_le_bytes(*id)));
            }
            rest
        }
        OP_NEXT => {
            let (r, rest) = b.split_at_checked(NEXT_LEN - 1)?;
            f(Op::Next(Next { seq: u64_at(r, 0), slot: u32_at(r, 8), slots: u32_at(r, 12) }));
            rest
        }
        OP_TAKEN => {
            let (r, rest) = b.split_at_checked(TAKEN_LEN - 1)?;
            f(Op::Taken(u32_at(r, 0)));
            rest
        }
        _ => return None,
    };
    Some(rest)
}

/// Appends one record. `time_ms` is given exactly when the frame has `FLAG_TIMES`.
pub(crate) fn put_record(out: &mut Vec<u8>, kind: u32, time_ms: Option<u64>, payload: &[u8]) {
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&kind.to_le_bytes());
    if let Some(t) = time_ms {
        out.extend_from_slice(&t.to_le_bytes());
    }
    out.extend_from_slice(payload);
}

pub(crate) struct Record {
    pub kind: u32,
    pub time_ms: u64,
    /// Payload range inside the record section.
    pub start: usize,
    pub end: usize,
}

/// Decodes the record at `rec` in a record section.
pub(crate) fn read_record(section: &[u8], rec: usize, frame: &FrameHeader) -> Option<Record> {
    let times = frame.flags & FLAG_TIMES != 0;
    let start = rec.checked_add(RECORD_HEADER_LEN + if times { 8 } else { 0 })?;
    if start > section.len() {
        return None;
    }
    let end = start.checked_add(u32_at(section, rec) as usize)?;
    (end <= section.len()).then(|| Record {
        kind: u32_at(section, rec + 4),
        time_ms: if times { u64_at(section, rec + 8) } else { frame.time_ms },
        start,
        end,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins the byte layout. If this fails, bump `VERSION` and docs/format.md.
    #[test]
    fn layout_is_pinned() {
        let sb = Superblock { segment_size: 1 << 20, uuid: 0x1122334455667788 };
        let b = sb.encode();
        assert_eq!(&b[..24], b"PMQUEUE\0\x01\0\0\0\0\0\x10\0\x88\x77\x66\x55\x44\x33\x22\x11");
        assert_eq!(Superblock::decode(&b).unwrap(), sb);

        let h =
            SegmentHeader { seq: 7, slot: 3, slots: 2, check_from: 6, link: 0xABCD, first_id: 12 };
        let b = h.encode(9);
        assert_eq!(&b[4..8], b"SEGM");
        assert_eq!(
            [b[8], b[16], b[24], b[28], b[32], b[40], b[41], b[48]],
            [9, 7, 3, 2, 6, 0xCD, 0xAB, 12]
        );
        assert_eq!(SegmentHeader::decode(&b, 9, 3), Some(h));
        assert_eq!(SegmentHeader::decode(&b, 9, 4), None, "header copied to another slot");
        assert_eq!(SegmentHeader::decode(&b, 8, 3), None, "header from another file");
        assert_eq!(h.key(9), 3_533_039_733);

        let mut f = FrameHeader {
            crc: 0,
            prev: 1,
            salt: 2,
            flags: FLAG_TIMES,
            body_len: 40,
            ctl_len: 30,
            first_id: 5,
            count: 6,
            body_crc: 7,
            time_ms: 8,
            synced: 9,
        };
        let place = Place { segment: 77, off: 640 };
        let mut b = [0; FRAME_HEADER_LEN];
        f.crc = f.encode_into(&mut b, place);
        let fields = [b[4], b[8], b[12], b[16], b[20], b[24], b[32], b[36], b[40], b[46]];
        assert_eq!(fields, [1, 2, 9, 40, 30, 5, 6, 7, 8, 4]);
        assert_eq!(FrameHeader::decode(&b, place), Some(f));
        assert_eq!(FrameHeader::decode(&b, Place { off: 648, ..place }), None);
        assert_eq!(FrameHeader::decode(&b, Place { segment: 78, ..place }), None);
        for i in 0..FRAME_HEADER_LEN {
            b[i] ^= 0x10;
            assert_eq!(FrameHeader::decode(&b, place), None, "flipped a bit in byte {i}");
            b[i] ^= 0x10;
        }
    }

    #[test]
    fn ops_round_trip_and_reject_truncation() {
        let c = Cursor { seg: 1, frame: 2, rec: 3, id: 4 };
        let l = Lease { seg: 5, frame: 6, rec: 7, attempts: 8, deadline_ms: 9 };
        let n = Next { seq: 10, slot: 11, slots: 12 };
        let mut b = Vec::new();
        put_cursor(&mut b, &c);
        assert_eq!(b.len(), CURSOR_LEN);
        put_leases(&mut b, [(1, &l), (2, &l)].into_iter());
        assert_eq!(b.len(), CURSOR_LEN + LEASE_HEAD_LEN + 2 * LEASE_ENTRY_LEN);
        put_acks(&mut b, &[20, 21]);
        put_next(&mut b, &n);
        let mut ops = Vec::new();
        read_ops(&b, |op| ops.push(op)).unwrap();
        let want = [
            Op::Cursor(c),
            Op::Lease(1, l),
            Op::Lease(2, l),
            Op::Ack(20),
            Op::Ack(21),
            Op::Next(n),
        ];
        assert_eq!(ops, want);
        assert!(read_ops(&b[..b.len() - 1], |_| {}).is_none());
        assert!(read_ops(&[99], |_| {}).is_none());
        assert!(read_ops(&[OP_LEASE, 255, 255, 255, 255], |_| {}).is_none());
    }
}
