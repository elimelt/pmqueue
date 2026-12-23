//! The log: appending, recovery, following other writers, and space reuse.
//!
//! Every change to the queue is one checksummed frame appended to a log. The
//! state in memory is only what replaying that log gives, so a handle that
//! falls behind another process catches up by reading the frames it missed.
//! `docs/design.md` explains the reasoning, `docs/format.md` the bytes.

use std::cell::Cell;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::commit::Gate;
use crate::env;
use crate::error::{Error, Result};
use crate::format::*;
use crate::message::Message;
use crate::storage::Storage;

/// A position in the log: segment sequence number, then offset in the segment.
pub(crate) type Pos = (u64, u64);

/// How much a consumer reads at once when there is a backlog.
const READ_AHEAD: u64 = 256 << 10;
/// How much is worth reading for nothing if it saves another read.
const NEAR: u64 = 4 << 10;
/// A synced commit that makes the file longer also has to sync the new length,
/// which takes about as long again. So it writes zeros after itself, at least
/// this many bytes and room for several commits like it. The next ones then
/// overwrite those. Commits larger than `FILL_LIMIT` would gain nothing.
const FILL: u64 = 256 << 10;
const FILL_LIMIT: u64 = 128 << 10;
/// Zeros written after every frame, so that a handle that knows an older end of
/// the log can tell "nothing yet" from "something is wrong".
const MARK: usize = 8;
/// Slots are reused only once it is on disk that they are free. When this much
/// waits for that, it is worth a sync, whatever the durability level.
const REUSE_BARRIER: u64 = if cfg!(any(test, fuzzing)) { 16 << 10 } else { 16 << 20 };
/// At most this much log is written without a sync in between. It bounds what
/// recovery may have to check.
const GROWTH_BARRIER: u64 = if cfg!(any(test, fuzzing)) { 32 << 10 } else { 256 << 20 };

#[derive(Debug, Clone, Copy)]
struct Segment {
    slot: u32,
    slots: u32,
    key: u32,
    first_id: u64,
    leased: u32,
}

struct Tail {
    seq: u64,
    slot: u32,
    slots: u32,
    off: u64,
    /// Checksum of the last frame, which the next one has to name.
    crc: u32,
    /// Where that frame is.
    last: u64,
    key: u32,
    first_id: u64,
    /// How much of the segment its own frames say was on disk.
    synced: u32,
    /// Set once the segment has its END frame.
    sealed: Option<Next>,
}

struct State {
    tail: Tail,
    next_id: u64,
    cursor: Cursor,
    leases: BTreeMap<u64, Lease>,
    /// The same leases by deadline.
    due: BTreeSet<(u64, u64)>,
    /// Segments that hold undelivered or leased messages, and the tail. Empty
    /// while recovery replays the log.
    segments: BTreeMap<u64, Segment>,
    slot_count: u32,
    free: BTreeSet<u32>,
    /// Slots whose messages are all gone, with the log position that proves it.
    /// They can be overwritten once that position is on disk.
    freed: Vec<(Pos, u32)>,
    /// Set when recovery has gone past a damaged frame. That frame may have
    /// handed out messages.
    lost_track: Option<LostTrack>,
}

/// What is needed to find the messages that a damaged frame may have handed out.
#[derive(Default)]
struct LostTrack {
    /// Where the cursor was, and the id up to which it can't be told what
    /// happened. Known from the first later frame that moves the cursor.
    gaps: Vec<(Cursor, u64)>,
    /// Whether that frame is still to come.
    open: bool,
    /// Messages acknowledged since.
    acked: BTreeSet<u64>,
}

impl State {
    /// Before the first segment.
    fn empty() -> State {
        State {
            tail: Tail {
                seq: 0,
                slot: 0,
                slots: 1,
                off: 0,
                crc: 0,
                last: 0,
                key: 0,
                first_id: 1,
                synced: 0,
                sealed: None,
            },
            next_id: 1,
            cursor: Cursor { seg: 0, frame: 0, rec: 0, id: 1 },
            leases: BTreeMap::new(),
            due: BTreeSet::new(),
            segments: BTreeMap::new(),
            slot_count: 0,
            free: BTreeSet::new(),
            freed: Vec::new(),
            lost_track: None,
        }
    }
}

/// Whether there are only zeros where the first commit goes and after it. If a
/// crash interrupted the creation of the file, anything may be before that.
fn holds_nothing(io: &impl Storage) -> Result<bool> {
    let mut at = DATA_START + (SEGMENT_HEADER_LEN + snapshot_len(0)) as u64;
    let mut buf = vec![0; 64 << 10];
    loop {
        let n = io.read_at(&mut buf, at)?;
        if buf[..n].iter().any(|&b| b != 0) {
            return Ok(false);
        }
        if n < buf.len() {
            return Ok(true);
        }
        at += n as u64;
    }
}

/// A piece of a segment held in memory. Messages handed out keep it alive.
#[derive(Default)]
struct Chunk {
    buf: Arc<Vec<u8>>,
    seg: u64,
    start: u64,
    len: u64,
    /// The frame at this offset passed its checksum.
    checked: Option<(u64, FrameHeader)>,
}

impl Chunk {
    fn get(&self, seg: u64, off: u64, len: u64) -> Option<&[u8]> {
        let hit = self.seg == seg
            && off >= self.start
            && off.saturating_add(len) <= self.start + self.len;
        let at = off.wrapping_sub(self.start) as usize;
        hit.then(|| &self.buf[at..at + len as usize])
    }
}

/// Frames that are part of the state already and still have to be written.
#[derive(Default)]
struct Held {
    buf: Vec<u8>,
    /// Where they go in the file.
    at: u64,
    fill: bool,
}

/// What `commit` has to put in a frame header.
#[derive(Default)]
struct Part {
    flags: u16,
    ctl_len: u32,
    count: u32,
    time_ms: u64,
    body_crc: Option<u32>,
}

/// Proof of one delivery of one message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Receipt {
    pub(crate) queue: u64,
    pub(crate) id: u64,
    pub(crate) attempt: u32,
}

/// Counters describing a queue at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Messages waiting for their first delivery.
    pub ready: u64,
    /// Messages delivered and not acknowledged, whether or not their lease ran out.
    pub in_flight: u64,
    /// Size of the file in bytes.
    pub file_size: u64,
    /// Bytes of the file that new messages can reuse.
    pub reusable: u64,
}

pub(crate) struct Config {
    pub segment_size: u32,
    pub max_size: Option<u64>,
}

pub(crate) struct Engine<S> {
    io: Arc<S>,
    gate: Arc<Gate>,
    uuid: u64,
    segment_size: u64,
    max_size: Option<u64>,
    salt: u32,
    /// A lower bound; other handles may have made the file longer.
    file_len: u64,
    st: State,
    wbuf: Vec<u8>,
    /// Whether to collect commits in `held` and write them together.
    hold: bool,
    held: Held,
    /// Only here so that `take` doesn't have to allocate them.
    found: Vec<Message>,
    leased: Vec<(u64, Lease)>,
    /// Where the last write ended.
    written: Pos,
    /// Scratch space for `follow`, and which part of the tail segment it holds.
    scan: Vec<u8>,
    scan_start: u64,
    /// `scan` goes to the end of the file.
    scan_ends: bool,
    live: Chunk,
    redo: Chunk,
    /// A write failed, so the file may hold more than this state knows about.
    suspect: bool,
    /// The state is being rebuilt, so it need not make sense yet.
    recovering: bool,
    /// Recovery cut off something that may have been damaged. It may also have
    /// been what said that earlier parts were on disk.
    cut: bool,
}

#[derive(Clone, Copy)]
enum Side {
    /// Reads at the cursor.
    Live,
    /// Reads of messages that are delivered again.
    Redo,
}

fn snapshot_len(leases: usize) -> usize {
    let lease_len = if leases == 0 { 0 } else { LEASE_HEAD_LEN + leases * LEASE_ENTRY_LEN };
    (FRAME_HEADER_LEN + CURSOR_LEN + lease_len).next_multiple_of(ALIGN)
}

impl<S: Storage> Engine<S> {
    /// Opens or creates the queue in `io`. The caller holds the file lock.
    /// Returns whether the file was created.
    pub fn open(io: Arc<S>, gate: Arc<Gate>, config: &Config) -> Result<(Self, bool)> {
        let mut page = [0; DATA_START as usize];
        let n = io.read_at(&mut page, 0)?;
        let head: [u8; SUPERBLOCK_LEN] = *page.first_chunk().expect("fits");
        // A crash while creating the file can leave zeros where the superblock
        // belongs, in a file of less than two pages. Anything else is not ours.
        let create =
            page.iter().all(|&b| b == 0) && io.len()? <= 2 * DATA_START && holds_nothing(&*io)?;
        let sb = if create {
            Superblock { segment_size: config.segment_size, uuid: env::random() }
        } else {
            match Superblock::decode(&head) {
                Err(Error::NotAQueue) if crate::legacy::is_header(&page[..n], io.len()?) => {
                    return Err(Error::LegacyJavaFile);
                }
                other => other?,
            }
        };
        let mut engine = Engine {
            file_len: io.len()?,
            io,
            gate,
            uuid: sb.uuid,
            segment_size: u64::from(sb.segment_size),
            max_size: config.max_size,
            salt: env::random() as u32,
            st: State::empty(),
            wbuf: Vec::new(),
            hold: false,
            held: Held::default(),
            found: Vec::new(),
            leased: Vec::new(),
            written: (0, 0),
            scan: Vec::new(),
            scan_start: 0,
            scan_ends: false,
            live: Chunk::default(),
            redo: Chunk::default(),
            suspect: false,
            recovering: false,
            cut: false,
        };
        if create {
            engine.create(Some(sb))?;
        } else {
            engine.recover()?;
            engine.harden()?;
        }
        Ok((engine, create))
    }

    /// Makes what recovery found durable. What it read may only be in the page
    /// cache, and worse, may stay there: after a failed write the kernel takes
    /// the page for clean, and no later sync writes it. So write it again.
    fn harden(&mut self) -> Result<()> {
        let (from_seq, from_off) = self.gate.durable();
        let (tail_seq, tail_off) = self.tail();
        let mut len = 0;
        for (&seq, s) in self.st.segments.range(from_seq..) {
            let from = if seq == from_seq { from_off } else { 0 };
            let to = if seq == tail_seq { tail_off } else { self.capacity(s.slots) };
            let bytes = self.read_segment(s.slot, from, to.max(from))?;
            self.io.write_at(&bytes, self.base(s.slot) + from)?;
            len += bytes.len();
        }
        self.barrier()?;
        if len > 64 << 10 || std::mem::take(&mut self.cut) {
            // An empty frame, just to say how much is on disk, so that the next
            // one to open the queue doesn't have to do all of that again.
            self.commit_control(vec![0; FRAME_HEADER_LEN], false)?;
        }
        Ok(())
    }

    /// Writes an empty queue: the superblock if given, and the first segment.
    fn create(&mut self, sb: Option<Superblock>) -> Result<()> {
        let next = Next { seq: 1, slot: 0, slots: 1 };
        let mut image = Vec::new();
        let at = match sb {
            Some(sb) => {
                image.resize(DATA_START as usize, 0);
                image[..SUPERBLOCK_LEN].copy_from_slice(&sb.encode());
                0
            }
            None => DATA_START,
        };
        let entry = self.segment_image(&next, &mut image);
        self.io.write_at(&image, at)?;
        self.gate.sync_now(&*self.io)?;
        self.file_len = self.file_len.max(at + image.len() as u64);
        self.enter(next, entry);
        self.gate.raise((1, self.st.tail.off));
        Ok(())
    }

    // ---- positions ----

    fn base(&self, slot: u32) -> u64 {
        DATA_START + u64::from(slot) * self.segment_size
    }

    fn capacity(&self, slots: u32) -> u64 {
        u64::from(slots) * self.segment_size
    }

    pub fn tail(&self) -> Pos {
        (self.st.tail.seq, self.st.tail.off)
    }

    fn corrupt(&self, what: &'static str, seg: u64, off: u64) -> Error {
        let slot = if seg == self.st.tail.seq {
            self.st.tail.slot
        } else {
            self.st.segments.get(&seg).map_or(0, |s| s.slot)
        };
        Error::Corrupt { what, offset: self.base(slot).saturating_add(off) }
    }

    // ---- state changes, shared by local commits, followers and recovery ----

    fn apply(&mut self, h: &FrameHeader, ctl: &[u8], start: u64) -> Result<()> {
        self.st.tail.off = start + h.frame_len();
        self.st.tail.crc = h.crc;
        self.st.tail.last = start;
        self.st.tail.synced = self.st.tail.synced.max(h.synced);
        let mut next = None;
        let mut taken = None;
        let parsed = read_ops(ctl, |op| match op {
            Op::Cursor(c) => {
                // Whoever wrote this had the cursor here before.
                let from = c.id.saturating_sub(taken.unwrap_or(0).into());
                let open = self.st.lost_track.as_mut().is_some_and(|l| std::mem::take(&mut l.open));
                if from > self.st.cursor.id && (open || taken.is_some()) {
                    if self.recovering {
                        let gap = (self.st.cursor, from);
                        self.st.lost_track.get_or_insert_default().gaps.push(gap);
                    } else {
                        self.suspect = true;
                    }
                }
                self.set_cursor(c);
            }
            Op::Lease(id, lease) => self.set_lease(id, lease),
            Op::Ack(id) => {
                if let Some(lost) = &mut self.st.lost_track {
                    lost.acked.insert(id);
                }
                self.drop_lease(id);
            }
            Op::Next(n) => next = Some(n),
            Op::Taken(n) => taken = Some(n),
        });
        let next_ok =
            next.is_none_or(|n| n.seq == self.st.tail.seq + 1 && self.can_be(n.slot, n.slots));
        if parsed.is_none() || next.is_some() != (h.flags & FLAG_END != 0) || !next_ok {
            return Err(self.corrupt("control section", self.st.tail.seq, start));
        }
        if self.st.cursor.id == self.st.next_id {
            // Nothing before this frame is left to deliver, so skip past it.
            let frame = if h.count > 0 { start } else { self.st.tail.off };
            let (seg, id) = (self.st.tail.seq, self.st.cursor.id);
            self.set_cursor(Cursor { seg, frame, rec: 0, id });
        }
        let next_id = self.st.next_id.checked_add(h.count.into());
        let Some(next_id) = next_id.filter(|id| self.st.cursor.id <= *id) else {
            return Err(self.corrupt("message id", self.st.tail.seq, start));
        };
        self.st.next_id = next_id;
        if let Some(n) = next {
            for slot in n.slot..n.slot.saturating_add(n.slots) {
                self.st.free.remove(&slot);
            }
            self.st.freed.retain(|&(_, s)| s < n.slot || s - n.slot >= n.slots);
            self.st.slot_count = self.st.slot_count.max(n.slot.saturating_add(n.slots));
            self.st.tail.sealed = next;
        }
        Ok(())
    }

    fn set_cursor(&mut self, c: Cursor) {
        // The same as in `set_lease`.
        self.suspect |= c.id < self.st.cursor.id && !self.recovering;
        let moved = c.seg > self.st.cursor.seg;
        self.st.cursor = c;
        if moved {
            let done: Vec<u64> = self
                .st
                .segments
                .range(..c.seg)
                .filter(|(_, s)| s.leased == 0)
                .map(|(&seq, _)| seq)
                .collect();
            done.into_iter().for_each(|seq| self.release_segment(seq));
        }
    }

    fn set_lease(&mut self, id: u64, lease: Lease) {
        self.st.due.insert((lease.deadline_ms, id));
        match self.st.leases.insert(id, lease) {
            Some(old) if old.deadline_ms != lease.deadline_ms => {
                self.st.due.remove(&(old.deadline_ms, id));
            }
            Some(_) => {}
            None => match self.st.segments.get_mut(&lease.seg) {
                Some(s) => s.leased += 1,
                // Somebody found out that a message we took for gone isn't.
                None => self.suspect |= !self.recovering,
            },
        }
    }

    fn drop_lease(&mut self, id: u64) {
        let Some(lease) = self.st.leases.remove(&id) else { return };
        self.st.due.remove(&(lease.deadline_ms, id));
        if let Some(s) = self.st.segments.get_mut(&lease.seg) {
            s.leased -= 1;
            if s.leased == 0 && lease.seg < self.st.cursor.seg {
                self.release_segment(lease.seg);
            }
        }
    }

    fn release_segment(&mut self, seq: u64) {
        if let Some(s) = self.st.segments.remove(&seq) {
            let proof = self.tail();
            self.st.freed.extend((s.slot..s.slot + s.slots).map(|slot| (proof, slot)));
        }
    }

    /// Makes a segment whose header and snapshot are in place the tail.
    fn enter(&mut self, next: Next, entry: Start) {
        let (before, before_first_id) = (self.st.tail.seq, self.st.tail.first_id);
        let first_id = self.st.next_id;
        self.st.tail = Tail {
            seq: next.seq,
            slot: next.slot,
            slots: next.slots,
            off: entry.off,
            crc: entry.crc,
            last: SEGMENT_HEADER_LEN as u64,
            key: entry.key,
            first_id,
            synced: 0,
            sealed: None,
        };
        self.st.slot_count = self.st.slot_count.max(next.slot + next.slots);
        let segment =
            Segment { slot: next.slot, slots: next.slots, key: entry.key, first_id, leased: 0 };
        self.st.segments.insert(next.seq, segment);
        let id = self.st.cursor.id;
        if id == self.st.next_id {
            self.set_cursor(Cursor { seg: next.seq, frame: entry.off, rec: 0, id });
        } else if before_first_id == first_id && before > self.st.cursor.seg {
            // The segment before held no messages, only acknowledgements and
            // the like, and the new snapshot makes those obsolete.
            self.release_segment(before);
        }
    }

    // ---- writing ----

    /// Appends the header and first frame of segment `next` to `out`.
    fn segment_image(&self, next: &Next, out: &mut Vec<u8>) -> Start {
        let header = self.header_after(*next);
        let key = header.key(self.uuid);
        out.extend_from_slice(&header.encode(self.uuid));
        let frame = out.len();
        let off = (SEGMENT_HEADER_LEN + snapshot_len(self.st.leases.len())) as u64;
        out.resize(frame + FRAME_HEADER_LEN, 0);
        let mut cursor = self.st.cursor;
        if cursor.id == self.st.next_id {
            cursor = Cursor { seg: next.seq, frame: off, rec: 0, id: cursor.id };
        }
        put_cursor(out, &cursor);
        put_leases(out, self.st.leases.iter().map(|(&id, l)| (id, l)));
        let body = &out[frame + FRAME_HEADER_LEN..];
        let h = FrameHeader {
            crc: 0,
            prev: key,
            salt: self.salt,
            synced: 0,
            body_len: body.len() as u32,
            ctl_len: body.len() as u32,
            first_id: self.st.next_id,
            count: 0,
            body_crc: crc32fast::hash(body),
            time_ms: env::now_ms(),
            flags: FLAG_SNAPSHOT,
        };
        let place = Place { segment: key, off: SEGMENT_HEADER_LEN as u64 };
        let crc = h.encode_into(&mut out[frame..], place);
        out.resize(frame - SEGMENT_HEADER_LEN + off as usize + MARK, 0);
        Start { off, crc, key }
    }

    /// Finishes the frame in `buf`, whose header is still blank, appends it to
    /// the log and applies it. On error nothing changed.
    fn commit(&mut self, buf: &mut Vec<u8>, part: Part, fill: bool) -> Result<Pos> {
        let body_len = buf.len() - FRAME_HEADER_LEN;
        // Leaves room for a segment header, snapshot and END frame in u32 math.
        if body_len > (u32::MAX - (1 << 20)) as usize {
            return Err(Error::TooLarge);
        }
        let len = buf.len().next_multiple_of(ALIGN) as u64;
        loop {
            if let Some(next) = self.st.tail.sealed {
                self.start_segment(next)?;
            }
            let room = self.capacity(self.st.tail.slots) - self.st.tail.off;
            if len + END_FRAME_LEN as u64 <= room {
                break;
            }
            let next = self.plan_segment(len, part.count > 0)?;
            let mut end = vec![0; FRAME_HEADER_LEN];
            put_next(&mut end, &next);
            let ctl_len = (end.len() - FRAME_HEADER_LEN) as u32;
            self.write_frame(
                &mut end,
                Part { flags: FLAG_END, ctl_len, ..Part::default() },
                false,
            )?;
        }
        self.write_frame(buf, part, fill)?;
        Ok(self.tail())
    }

    fn write_frame(&mut self, buf: &mut Vec<u8>, part: Part, fill: bool) -> Result<()> {
        let body = &buf[FRAME_HEADER_LEN..];
        let mut h = FrameHeader {
            crc: 0,
            prev: self.st.tail.crc,
            salt: self.salt,
            synced: self.synced_here(),
            body_len: body.len() as u32,
            ctl_len: part.ctl_len,
            first_id: self.st.next_id,
            count: part.count,
            body_crc: part.body_crc.unwrap_or_else(|| crc32fast::hash(body)),
            time_ms: part.time_ms,
            flags: part.flags,
        };
        let start = self.st.tail.off;
        h.crc = h.encode_into(buf, Place { segment: self.st.tail.key, off: start });
        buf.resize(buf.len().next_multiple_of(ALIGN), 0);

        let at = self.base(self.st.tail.slot) + start;
        if self.hold && (buf.len() as u64) < FILL_LIMIT {
            if self.held.buf.is_empty() {
                (self.held.at, self.held.fill) = (at, false);
            }
            self.held.buf.extend_from_slice(buf);
            self.held.fill |= fill;
            if self.held.buf.len() as u64 >= READ_AHEAD || part.flags & FLAG_END != 0 {
                self.write_frames(None, 0, fill, part.flags)?;
            }
        } else {
            self.flush()?;
            self.write_frames(Some(buf), at, fill, part.flags)?;
        }
        let ctl = FRAME_HEADER_LEN..FRAME_HEADER_LEN + part.ctl_len as usize;
        let is_next = part.count > 0 && self.st.cursor.id == self.st.next_id;
        self.apply(&h, &buf[ctl], start)?;
        if self.held.buf.is_empty() {
            self.written = self.tail();
            if is_next && buf.len() as u64 <= FILL_LIMIT {
                self.keep(buf, start, h);
            }
        }
        Ok(())
    }

    /// Keeps the frame with the next message to deliver in memory, so that its
    /// consumer doesn't have to read it. `buf` gets another buffer for it.
    fn keep(&mut self, buf: &mut Vec<u8>, off: u64, h: FrameHeader) {
        let len = buf.len() as u64;
        match Arc::get_mut(&mut self.live.buf) {
            Some(old) => std::mem::swap(old, buf),
            None => self.live.buf = Arc::new(std::mem::take(buf)),
        }
        (self.live.seg, self.live.start, self.live.len) = (self.st.tail.seq, off, len);
        self.live.checked = Some((off, h));
    }

    /// Writes what is held.
    pub fn flush(&mut self) -> Result<()> {
        if !self.held.buf.is_empty() {
            self.write_frames(None, 0, false, 0)?;
            self.written = self.tail();
        }
        Ok(())
    }

    /// Writes frames that end with one with these flags: `buf` to `at`, or those
    /// that are held.
    fn write_frames(
        &mut self,
        buf: Option<&mut Vec<u8>>,
        at: u64,
        fill: bool,
        flags: u16,
    ) -> Result<()> {
        let mut held = std::mem::take(&mut self.held);
        let (buf, at, fill) = match buf {
            Some(buf) => (buf, at, fill),
            None => (&mut held.buf, held.at, fill || held.fill),
        };
        let len = buf.len();
        if flags & FLAG_END == 0 {
            buf.resize(len + MARK, 0);
        }
        let end = at + buf.len() as u64;
        if end > self.file_len && fill && (len as u64) < FILL_LIMIT {
            self.fill_after(end, 8 * len as u64)?;
        }
        let result = self.write(buf, at);
        buf.truncate(len);
        if result.is_ok() {
            self.file_len = self.file_len.max(end);
        }
        held.buf.clear();
        self.held = held;
        result
    }

    /// Collects what the following commits write, until `hold(false)`.
    pub fn hold(&mut self, yes: bool) -> Result<()> {
        self.hold = yes;
        if yes { Ok(()) } else { self.flush() }
    }

    /// Whether the state may not be what the file says.
    pub fn is_suspect(&self) -> bool {
        self.suspect
    }

    /// What is written, but not what is only held.
    pub fn written(&self) -> Pos {
        self.written
    }

    /// Writes zeros from `at` in the tail segment, if the file ends before that.
    fn fill_after(&mut self, at: u64, room: u64) -> Result<()> {
        // Somebody else may have made it longer.
        self.file_len = self.file_len.max(self.io.len()?);
        if at > self.file_len {
            let segment = self.base(self.st.tail.slot) + self.capacity(self.st.tail.slots);
            let to = at.next_multiple_of(FILL.max(room)).min(segment);
            // Only for speed, so a full disk is no reason to fail here.
            if self.io.write_at(&vec![0; (to - at) as usize], at).is_ok() {
                self.file_len = to;
            }
        }
        Ok(())
    }

    /// Whether a segment can have these slots. There is no point in one that is
    /// much larger than the largest commit, or that begins far behind the end of
    /// the file.
    fn can_be(&self, slot: u32, slots: u32) -> bool {
        let end = slot.checked_add(slots);
        let largest = (1 << 34) / self.segment_size;
        let far = self.file_len / self.segment_size + (1 << 16);
        slots > 0 && end.is_some() && u64::from(slots) <= largest && u64::from(slot) <= far
    }

    /// Offset in the tail segment up to which the log is known to be on disk.
    fn synced_here(&self) -> u32 {
        let (seq, off) = self.gate.durable();
        if seq == self.st.tail.seq { u32::try_from(off).unwrap_or(u32::MAX) } else { 0 }
    }

    /// Writes the start of the segment that the tail's END frame names.
    fn start_segment(&mut self, next: Next) -> Result<()> {
        self.flush()?;
        let mut image = Vec::new();
        let entry = self.segment_image(&next, &mut image);
        let at = self.base(next.slot);
        self.write(&image, at)?;
        self.file_len = self.file_len.max(at + image.len() as u64);
        self.enter(next, entry);
        self.written = self.tail();
        Ok(())
    }

    fn write(&mut self, buf: &[u8], at: u64) -> Result<()> {
        self.io.write_at(buf, at).map_err(|e| {
            self.suspect = true;
            // The part that didn't make it may be nothing but zeros, which leaves
            // a valid frame behind. Take it back, as the caller is told that
            // this failed and may try again.
            let _ = self.io.write_at(&[0; MARK], at);
            Error::Io(e)
        })
    }

    /// Syncs while holding the engine, so that freed slots become reusable.
    fn barrier(&mut self) -> Result<()> {
        self.flush()?;
        self.gate.sync_now(&*self.io)?;
        self.gate.raise(self.tail());
        Ok(())
    }

    fn reclaim(&mut self) {
        let durable = self.gate.durable();
        let free = &mut self.st.free;
        self.st.freed.retain(|&(proof, slot)| {
            let ready = proof <= durable;
            if ready {
                free.insert(slot);
            }
            !ready
        });
    }

    /// Lowest run of `slots` free slots.
    fn find_free(&self, slots: u32) -> Option<u32> {
        let (mut start, mut len) = (0, 0);
        for &slot in &self.st.free {
            if len > 0 && slot == start + len {
                len += 1;
            } else {
                (start, len) = (slot, 1);
            }
            if len == slots {
                return Some(start);
            }
        }
        None
    }

    /// Picks slots for a new segment that has to hold a frame of `len` bytes.
    fn plan_segment(&mut self, len: u64, is_push: bool) -> Result<Next> {
        let snapshot = snapshot_len(self.st.leases.len()) as u64;
        let need = (SEGMENT_HEADER_LEN + END_FRAME_LEN) as u64 + snapshot + len;
        // Many leases must not leave a segment with room for little else.
        let slots = need.max(2 * snapshot).div_ceil(self.segment_size);
        let slots = u32::try_from(slots).map_err(|_| Error::TooLarge)?;

        let seq = self.st.tail.seq + 1;
        let undurable = self.st.tail.seq.saturating_sub(self.gate.durable().0);
        if undurable >= (GROWTH_BARRIER / self.segment_size).max(2) {
            self.barrier()?;
        }
        self.reclaim();
        let mut slot = self.find_free(slots);
        if slot.is_none()
            && self.st.freed.len() as u64
                >= (REUSE_BARRIER / self.segment_size).max(u64::from(slots).max(2))
        {
            self.barrier()?;
            self.reclaim();
            slot = self.find_free(slots);
        }
        if let Some(slot) = slot {
            return Ok(Next { seq, slot, slots });
        }

        let slot = self.st.slot_count;
        slot.checked_add(slots).ok_or(Error::TooLarge)?;
        let new_size = self.base(slot) + self.capacity(slots);
        if self.max_size.is_some_and(|max| new_size > max) {
            if !self.st.freed.is_empty() {
                self.barrier()?;
                self.reclaim();
                if let Some(slot) = self.find_free(slots) {
                    return Ok(Next { seq, slot, slots });
                }
            }
            // Acknowledgements may go over the limit, or a full queue could
            // never be drained.
            if is_push {
                return Err(Error::Full);
            }
        }
        Ok(Next { seq, slot, slots })
    }

    // ---- reading ----

    /// Returns the checked header of the frame at `off`; its bytes are then in
    /// the chunk for `side`.
    fn load(&mut self, side: Side, seg: u64, off: u64) -> Result<FrameHeader> {
        let chunk = match side {
            Side::Live => &self.live,
            Side::Redo => &self.redo,
        };
        if let Some((at, h)) = chunk.checked
            && at == off
            && chunk.seg == seg
        {
            return Ok(h);
        }
        let Some(&Segment { slot, slots, key, .. }) = self.st.segments.get(&seg) else {
            return Err(self.corrupt("segment link", seg, off));
        };
        let base = self.base(slot);
        let mut limit = self.capacity(slots);
        if seg == self.st.tail.seq {
            limit = self.st.tail.off;
            if !self.held.buf.is_empty() {
                // What is held isn't in the file yet.
                if base + off >= self.held.at {
                    self.flush()?;
                } else {
                    limit = self.held.at - base;
                }
            }
        }
        let left = limit.saturating_sub(off);
        let chunk = match side {
            Side::Live => &mut self.live,
            Side::Redo => &mut self.redo,
        };
        chunk.checked = None;
        const HEAD: u64 = FRAME_HEADER_LEN as u64;
        if left < HEAD {
            return Err(self.corrupt("segment link", seg, off));
        }
        if chunk.get(seg, off, HEAD).is_none() {
            chunk.fill(&*self.io, base, seg, off, left.min(READ_AHEAD))?;
        }
        let place = Place { segment: key, off };
        let header = chunk.get(seg, off, HEAD).and_then(|b| FrameHeader::decode(b, place));
        let Some(h) = header.filter(|h| h.frame_len() <= left) else {
            return Err(self.corrupt("frame header", seg, off));
        };
        if chunk.get(seg, off, h.frame_len()).is_none() {
            chunk.fill(&*self.io, base, seg, off, h.frame_len().max(left.min(READ_AHEAD)))?;
        }
        match chunk.get(seg, off + HEAD, h.body_len.into()) {
            Some(body) if h.body_ok(body) => {
                chunk.checked = Some((off, h));
                Ok(h)
            }
            _ => Err(self.corrupt("frame body", seg, off)),
        }
    }

    fn body(&self, side: Side, off: u64, h: &FrameHeader) -> &[u8] {
        let chunk = match side {
            Side::Live => &self.live,
            Side::Redo => &self.redo,
        };
        chunk.get(chunk.seg, off + FRAME_HEADER_LEN as u64, h.body_len.into()).unwrap_or(&[])
    }

    /// Builds the message at `rec` in a loaded frame, and returns where the
    /// record ends.
    fn message(&self, side: Side, off: u64, h: &FrameHeader, rec: u32) -> Option<(Message, u32)> {
        let section = &self.body(side, off, h)[h.ctl_len as usize..];
        let r = read_record(section, rec as usize, h)?;
        let chunk = match side {
            Side::Live => &self.live,
            Side::Redo => &self.redo,
        };
        let at = (off - chunk.start) as usize + FRAME_HEADER_LEN + h.ctl_len as usize;
        let message = Message {
            id: 0,
            kind: r.kind,
            time_ms: r.time_ms,
            attempts: 1,
            buf: chunk.buf.clone(),
            start: at + r.start,
            end: at + r.end,
        };
        Some((message, r.end as u32))
    }

    /// Moves `c` to the next frame, crossing into the next segment at an END.
    fn next_frame(&self, c: &mut Cursor, h: &FrameHeader) -> Result<()> {
        c.rec = 0;
        if h.flags & FLAG_END == 0 {
            c.frame += h.frame_len();
            return Ok(());
        }
        // Not simply the segment that the END names: those without messages may
        // be gone. If one with messages is, the ids don't fit.
        match self.st.segments.range(c.seg + 1..).next() {
            Some((&seg, s)) if s.first_id == c.id => {
                (c.seg, c.frame) = (seg, SEGMENT_HEADER_LEN as u64);
                Ok(())
            }
            _ => Err(self.corrupt("segment link", c.seg, c.frame)),
        }
    }

    /// Reads the message at `c` and moves `c` past it.
    fn read_next(&mut self, c: &mut Cursor) -> Result<Option<(Message, Lease)>> {
        while c.id < self.st.next_id {
            let h = self.load(Side::Live, c.seg, c.frame)?;
            if c.rec >= h.body_len - h.ctl_len {
                self.next_frame(c, &h)?;
                continue;
            }
            let in_order = c.rec > 0 || c.id == h.first_id;
            let found = self.message(Side::Live, c.frame, &h, c.rec).filter(|_| in_order);
            let Some((mut message, end)) = found else {
                return Err(self.corrupt("record", c.seg, c.frame));
            };
            message.id = c.id;
            let lease =
                Lease { seg: c.seg, frame: c.frame, rec: c.rec, attempts: 1, deadline_ms: 0 };
            c.id += 1;
            c.rec = end;
            return Ok(Some((message, lease)));
        }
        Ok(None)
    }

    // ---- operations ----

    /// Appends messages that were encoded without holding the lock. Returns the
    /// id of the first one.
    pub fn push(&mut self, batch: &mut Batch, fill: bool) -> Result<(u64, Pos)> {
        let part = Part {
            flags: if batch.times { FLAG_TIMES } else { 0 },
            count: batch.count,
            time_ms: env::now_ms(),
            body_crc: Some(batch.body_crc),
            ctl_len: 0,
        };
        let id = self.st.next_id;
        let pos = self.commit(&mut batch.buf, part, fill)?;
        Ok((id, pos))
    }

    /// Delivers up to `max` messages: first those whose lease ran out, then new
    /// ones. With `lease_ms` they are leased, without it they are gone.
    pub fn take(
        &mut self,
        max: usize,
        lease_ms: Option<u64>,
        fill: bool,
        mut out: impl FnMut(Message),
    ) -> Result<Option<Pos>> {
        if max == 0 || (self.st.cursor.id == self.st.next_id && self.st.due.is_empty()) {
            return Ok(None);
        }
        let now = env::now_ms();
        let deadline_ms = lease_ms.map_or(0, |ms| now.saturating_add(ms));
        let mut messages = std::mem::take(&mut self.found);
        let mut leases = std::mem::take(&mut self.leased);
        messages.clear();
        leases.clear();
        let due: Vec<u64> =
            self.st.due.range(..=(now, u64::MAX)).take(max).map(|&(_, id)| id).collect();
        // Damage behind good messages is reported once those are gone.
        let mut damage = None;
        for &id in &due {
            let mut lease = self.st.leases[&id];
            match self.reread(id, &lease) {
                Ok(message) => {
                    lease.attempts = message.attempts;
                    lease.deadline_ms = deadline_ms;
                    messages.push(message);
                    if lease_ms.is_some() {
                        leases.push((id, lease));
                    }
                }
                Err(e) => {
                    damage = Some(e);
                    break;
                }
            }
        }
        let again = messages.len();
        let mut cursor = self.st.cursor;
        while messages.len() < max && damage.is_none() {
            let mut next = cursor;
            match self.read_next(&mut next) {
                Ok(Some((message, lease))) => {
                    cursor = next;
                    if lease_ms.is_some() {
                        leases.push((message.id, Lease { deadline_ms, ..lease }));
                    }
                    messages.push(message);
                }
                Ok(None) => break,
                Err(e) => damage = Some(e),
            }
        }
        if let Some(e) = damage
            && messages.is_empty()
        {
            return Err(e);
        }
        if messages.is_empty() {
            return Ok(None);
        }

        let mut buf = std::mem::take(&mut self.wbuf);
        buf.clear();
        buf.resize(FRAME_HEADER_LEN, 0);
        if lease_ms.is_some() {
            put_leases(&mut buf, leases.iter().map(|(id, l)| (*id, l)));
        } else {
            put_acks(&mut buf, &due[..again]);
        }
        // Last, because moving on releases segments that nothing is leased in.
        self.put_move(&mut buf, &cursor);
        let pos = self.commit_control(buf, fill)?;
        messages.drain(..).for_each(&mut out);
        // Not for ever, in case it was a huge batch.
        if messages.capacity() <= 1024 {
            (self.found, self.leased) = (messages, leases);
        }
        Ok(Some(pos))
    }

    /// Adds a move of the cursor, unless it is there already.
    fn put_move(&self, buf: &mut Vec<u8>, to: &Cursor) {
        if *to != self.st.cursor {
            if let Ok(count) = u32::try_from(to.id.saturating_sub(self.st.cursor.id)) {
                put_taken(buf, count);
            }
            put_cursor(buf, to);
        }
    }

    fn commit_control(&mut self, mut buf: Vec<u8>, fill: bool) -> Result<Pos> {
        let ctl_len = u32::try_from(buf.len() - FRAME_HEADER_LEN).map_err(|_| Error::TooLarge)?;
        let pos = self.commit(&mut buf, Part { ctl_len, ..Part::default() }, fill);
        self.wbuf = buf;
        pos
    }

    fn reread(&mut self, id: u64, lease: &Lease) -> Result<Message> {
        let h = self.load(Side::Redo, lease.seg, lease.frame)?;
        let is_in = id >= h.first_id && id - h.first_id < h.count.into();
        let found = self.message(Side::Redo, lease.frame, &h, lease.rec).filter(|_| is_in);
        let (mut message, _) =
            found.ok_or_else(|| self.corrupt("record", lease.seg, lease.frame))?;
        message.id = id;
        message.attempts = lease.attempts.saturating_add(1);
        Ok(message)
    }

    fn holds(&self, r: &Receipt) -> bool {
        r.queue == self.uuid && self.st.leases.get(&r.id).is_some_and(|l| l.attempts == r.attempt)
    }

    /// Acknowledges the receipts whose lease still stands; returns how many.
    pub fn ack(&mut self, receipts: &[Receipt], fill: bool) -> Result<(usize, Option<Pos>)> {
        let mut ids: Vec<u64> = receipts.iter().filter(|r| self.holds(r)).map(|r| r.id).collect();
        ids.sort_unstable();
        ids.dedup();
        if ids.is_empty() {
            return Ok((0, None));
        }
        let mut buf = std::mem::take(&mut self.wbuf);
        buf.clear();
        buf.resize(FRAME_HEADER_LEN, 0);
        put_acks(&mut buf, &ids);
        let pos = self.commit_control(buf, fill)?;
        Ok((ids.len(), Some(pos)))
    }

    /// Moves the end of a lease to `ms` from now.
    pub fn set_deadline(&mut self, r: &Receipt, ms: u64) -> Result<()> {
        if !self.holds(r) {
            return Err(Error::LeaseLost);
        }
        let mut lease = self.st.leases[&r.id];
        lease.deadline_ms = env::now_ms().saturating_add(ms);
        let mut buf = std::mem::take(&mut self.wbuf);
        buf.clear();
        buf.resize(FRAME_HEADER_LEN, 0);
        put_leases(&mut buf, [(r.id, &lease)].into_iter());
        self.commit_control(buf, false).map(|_| ())
    }

    /// Ends every lease, for a handle that knows no other consumer is alive.
    pub fn end_all_leases(&mut self) -> Result<()> {
        let now = env::now_ms();
        if self.st.due.last().is_none_or(|&(deadline, _)| deadline <= now) {
            return Ok(());
        }
        let mut ended = self.st.leases.clone();
        ended.values_mut().for_each(|l| l.deadline_ms = l.deadline_ms.min(now));
        let mut buf = vec![0; FRAME_HEADER_LEN];
        put_leases(&mut buf, ended.iter().map(|(&id, l)| (id, l)));
        self.commit_control(buf, false).map(|_| ())
    }

    /// When the first lease runs out.
    pub fn next_due(&self) -> Option<u64> {
        self.st.due.first().map(|&(t, _)| t)
    }

    pub fn stats(&mut self) -> Result<Stats> {
        let file_size = self.io.len()?;
        // Another handle may have cut off slots that were free.
        let slots = self.st.free.iter().chain(self.st.freed.iter().map(|(_, slot)| slot));
        let reusable = slots.filter(|&&slot| self.base(slot) < file_size).count() as u64;
        Ok(Stats {
            ready: self.st.next_id - self.st.cursor.id,
            in_flight: self.st.leases.len() as u64,
            file_size,
            reusable: reusable * self.segment_size,
        })
    }

    pub fn uuid(&self) -> u64 {
        self.uuid
    }

    pub fn next_id(&self) -> u64 {
        self.st.next_id
    }

    pub fn len(&self) -> u64 {
        self.st.next_id - self.st.cursor.id + self.st.leases.len() as u64
    }

    /// Reads and checks every message that is still in the queue, without
    /// changing anything.
    pub fn for_each(&mut self, mut f: impl FnMut(Message)) -> Result<()> {
        let leases: Vec<(u64, Lease)> = self.st.leases.iter().map(|(&id, &l)| (id, l)).collect();
        for (id, lease) in &leases {
            f(self.reread(*id, lease)?);
        }
        let mut cursor = self.st.cursor;
        while let Some((message, _)) = self.read_next(&mut cursor)? {
            f(message);
        }
        Ok(())
    }

    /// Gives up on messages at the front that fail their checksum. Returns how
    /// many were dropped.
    pub fn skip_damaged(&mut self) -> Result<u64> {
        let mut lost: Vec<u64> = Vec::new();
        let leases: Vec<(u64, Lease)> = self.st.leases.iter().map(|(&id, &l)| (id, l)).collect();
        for (id, lease) in leases {
            match self.reread(id, &lease) {
                Err(Error::Corrupt { .. }) => lost.push(id),
                other => drop(other?),
            }
        }
        let mut cursor = self.st.cursor;
        loop {
            let mut probe = cursor;
            match self.read_next(&mut probe) {
                Err(Error::Corrupt { .. }) => cursor = self.past_damage(probe)?,
                other => break drop(other?),
            }
        }
        if cursor == self.st.cursor && lost.is_empty() {
            return Ok(0);
        }
        let skipped = cursor.id - self.st.cursor.id;
        let mut buf = vec![0; FRAME_HEADER_LEN];
        put_acks(&mut buf, &lost);
        self.put_move(&mut buf, &cursor);
        self.commit_control(buf, false)?;
        Ok(skipped + lost.len() as u64)
    }

    /// Finds the first place after a damaged frame where reading can go on.
    fn past_damage(&self, at: Cursor) -> Result<Cursor> {
        if let Some(s) = self.st.segments.get(&at.seg) {
            let end =
                if at.seg == self.st.tail.seq { self.st.tail.off } else { self.capacity(s.slots) };
            let from = (at.frame + 1).min(end);
            let rest = self.read_segment(s.slot, from, end)?;
            let next = self.st.segments.range(at.seg + 1..).next();
            let link = match next {
                Some((&seq, s)) if seq == at.seg + 1 => {
                    self.read_segment_header(s.slot)?.map(|(h, _)| h.link)
                }
                _ => None,
            };
            let last_id = next.map_or(self.st.next_id, |(_, s)| s.first_id);
            let frames: Vec<_> = valid_frames(&rest, from, s.key).collect();
            let found = before_end(&frames, link).iter().find(|(_, h)| {
                h.first_id >= at.id && h.first_id.saturating_add(h.count.into()) <= last_id
            });
            if let Some(&(frame, h)) = found {
                return Ok(Cursor { seg: at.seg, frame, rec: 0, id: h.first_id });
            }
        }
        let mut later = self.st.segments.range(at.seg + 1..);
        Ok(match later.find(|(_, s)| s.first_id >= at.id) {
            Some((&seg, s)) => {
                Cursor { seg, frame: SEGMENT_HEADER_LEN as u64, rec: 0, id: s.first_id }
            }
            None => {
                let (seg, frame) = self.tail();
                Cursor { seg, frame, rec: 0, id: self.st.next_id }
            }
        })
    }

    /// Reads the part of a segment from `from` to `to`, or to the end of the file.
    fn read_segment(&self, slot: u32, from: u64, to: u64) -> Result<Vec<u8>> {
        let at = self.base(slot) + from;
        let len = to.saturating_sub(from).min(self.io.len()?.saturating_sub(at));
        let mut buf = vec![0; len as usize];
        let n = self.io.read_at(&mut buf, at)?;
        buf.truncate(n);
        Ok(buf)
    }

    /// Gives free space at the end of the file back to the file system.
    pub fn shrink(&mut self) -> Result<()> {
        self.barrier()?;
        self.reclaim();
        let tail = &self.st.tail;
        if tail.sealed.is_none() && self.st.free.first().is_some_and(|&s| s < tail.slot) {
            // Move the tail into the first hole.
            let next = self.plan_segment(0, false)?;
            let mut end = vec![0; FRAME_HEADER_LEN];
            put_next(&mut end, &next);
            let ctl_len = (end.len() - FRAME_HEADER_LEN) as u32;
            self.write_frame(
                &mut end,
                Part { flags: FLAG_END, ctl_len, ..Part::default() },
                false,
            )?;
            self.start_segment(next)?;
            self.barrier()?;
            self.reclaim();
        }
        while self.st.slot_count > 0 && self.st.free.remove(&(self.st.slot_count - 1)) {
            self.st.slot_count -= 1;
        }
        let end = self.base(self.st.slot_count);
        if self.io.len()? > end {
            self.io.truncate(end)?;
        }
        self.file_len = self.io.len()?;
        self.barrier()
    }

    // ---- recovery and following ----

    /// Brings the state up to date with the file before an operation. The
    /// caller holds the file lock. Only a shared queue has other writers.
    pub fn catch_up(&mut self, shared: bool) -> Result<()> {
        // Unless this works out, the state is not to be used.
        let suspect = std::mem::take(&mut self.suspect);
        let result = self.bring_up_to_date(suspect, shared);
        self.suspect |= result.is_err();
        result
    }

    fn bring_up_to_date(&mut self, suspect: bool, shared: bool) -> Result<()> {
        if suspect || (shared && (!self.follow(false)? || self.suspect)) {
            self.recover()?;
            self.suspect = false;
        }
        Ok(())
    }

    /// Makes `need` bytes at `off` in the tail segment available in `scan`.
    fn scan_window(&mut self, off: u64, need: u64, want: u64) -> Result<bool> {
        let end = self.scan_start + self.scan.len() as u64;
        if off >= self.scan_start && off + need <= end {
            return Ok(true);
        }
        let left = self.capacity(self.st.tail.slots) - off;
        if need > left || (self.scan_ends && off >= self.scan_start) {
            return Ok(false);
        }
        let at = self.base(self.st.tail.slot) + off;
        // Don't take a length from a damaged file at its word.
        if need > READ_AHEAD && at + need > self.io.len()?.next_multiple_of(ALIGN as u64) {
            return Ok(false);
        }
        let len = need.max(want.min(left)) as usize;
        self.scan.resize(len, 0);
        let n = self.io.read_at(&mut self.scan, at)?;
        self.scan.truncate(n);
        self.scan_start = off;
        self.scan_ends = n < len;
        Ok(n as u64 >= need)
    }

    /// Whether the tail is where this state has it. It isn't if the segment has
    /// been reused since, or if the last frame was damaged and whoever opened the
    /// queue after that has cut the log off there. Leaves what is behind the last
    /// frame in `scan`.
    fn tail_is_there(&mut self) -> Result<bool> {
        const HEAD: u64 = FRAME_HEADER_LEN as u64;
        let (last, off) = (self.st.tail.last, self.st.tail.off);
        let crc = self.st.tail.crc.to_le_bytes();
        // One read for both if they are close to each other.
        if off - last <= NEAR {
            let left = self.capacity(self.st.tail.slots) - last;
            self.scan_window(last, (off - last + HEAD).min(left), 0)?;
            return Ok(self.scan.starts_with(&crc));
        }
        let mut found = [0; 4];
        self.io.read_at(&mut found, self.base(self.st.tail.slot) + last)?;
        Ok(found == crc)
    }

    /// Applies frames past the tail until there are none. Returns `false` if
    /// this state is too old to go on from and has to be rebuilt.
    fn follow(&mut self, recovering: bool) -> Result<bool> {
        const HEAD: u64 = FRAME_HEADER_LEN as u64;
        let mut want = if recovering { READ_AHEAD } else { HEAD };
        self.scan.clear();
        (self.scan_start, self.scan_ends) = (self.st.tail.off, false);
        if !recovering && !self.tail_is_there()? {
            return Ok(false);
        }
        loop {
            if let Some(next) = self.st.tail.sealed {
                let Some((entry, agrees)) = self.read_entry(next)? else {
                    // Either nobody has written that segment yet, or it came
                    // and went. Only a full scan can tell.
                    return Ok(recovering);
                };
                self.enter(next, entry);
                self.scan.clear();
                self.scan_ends = false;
                if !agrees {
                    if !recovering {
                        return Ok(false);
                    }
                    self.take_stock(next)?;
                }
            }
            let off = self.st.tail.off;
            let mut frame = None;
            if self.scan_window(off, HEAD, want)? {
                let at = (off - self.scan_start) as usize;
                let place = Place { segment: self.st.tail.key, off };
                let h = FrameHeader::decode(&self.scan[at..], place);
                frame = h.filter(|h| h.prev == self.st.tail.crc);
            }
            if let Some(h) = frame {
                // The more there is, the more is likely to follow.
                want = (want * 4).clamp(NEAR, READ_AHEAD);
                if !self.scan_window(off, h.frame_len(), want)? {
                    frame = None;
                } else {
                    let at = (off - self.scan_start) as usize + FRAME_HEADER_LEN;
                    let scan = std::mem::take(&mut self.scan);
                    let body = &scan[at..at + h.body_len as usize];
                    if !h.body_ok(body) {
                        frame = None;
                    } else if h.first_id != self.st.next_id {
                        return Err(self.corrupt("frame order", self.st.tail.seq, off));
                    } else {
                        self.apply(&h, &body[..h.ctl_len as usize], off)?;
                    }
                    self.scan = scan;
                }
            }
            if frame.is_some() {
                continue;
            }
            // Whoever wrote the last frame put zeros after it. Anything else is
            // damage, or was left by somebody who died while writing.
            let at = (off - self.scan_start) as usize;
            let clean = self.scan.iter().skip(at).take(MARK).all(|&b| b == 0);
            return Ok(recovering || clean);
        }
    }

    /// Checks the start of segment `next`, which follows the current tail.
    /// Also returns whether its snapshot agrees with this state on what has been
    /// delivered.
    fn read_entry(&self, next: Next) -> Result<Option<(Start, bool)>> {
        let Some((header, key)) = self.read_segment_header(next.slot)? else {
            return Ok(None);
        };
        if header.seq != next.seq || header.link != self.st.tail.crc || header.slots != next.slots {
            return Ok(None);
        }
        let Some((h, body)) = self.read_snapshot(&header, key)? else { return Ok(None) };
        let (mut cursor, mut leases) = (0, 0);
        let _ = read_ops(&body, |op| match op {
            Op::Cursor(c) => cursor = c.id,
            Op::Lease(..) => leases += 1,
            _ => {}
        });
        let agrees = cursor == self.st.cursor.id && leases == self.st.leases.len();
        let off = SEGMENT_HEADER_LEN as u64 + h.frame_len();
        Ok(Some((Start { off, crc: h.crc, key }, agrees)))
    }

    fn read_segment_header(&self, slot: u32) -> Result<Option<(SegmentHeader, u32)>> {
        let mut b = [0; SEGMENT_HEADER_LEN];
        self.io.read_at(&mut b, self.base(slot))?;
        let header = SegmentHeader::decode(&b, self.uuid, slot);
        Ok(header
            .filter(|h| h.seq < u64::MAX / 2 && self.can_be(h.slot, h.slots))
            .map(|h| (h, h.key(self.uuid))))
    }

    fn read_snapshot(
        &self,
        header: &SegmentHeader,
        key: u32,
    ) -> Result<Option<(FrameHeader, Vec<u8>)>> {
        let at = self.base(header.slot) + SEGMENT_HEADER_LEN as u64;
        let mut head = [0; FRAME_HEADER_LEN];
        self.io.read_at(&mut head, at)?;
        let room = self.capacity(header.slots) - SEGMENT_HEADER_LEN as u64;
        let place = Place { segment: key, off: SEGMENT_HEADER_LEN as u64 };
        let h = FrameHeader::decode(&head, place).filter(|h| {
            h.prev == key && h.flags == FLAG_SNAPSHOT && h.count == 0 && h.frame_len() <= room
        });
        let Some(h) = h else { return Ok(None) };
        if h.frame_len() > READ_AHEAD
            && at + h.frame_len() > self.io.len()?.next_multiple_of(ALIGN as u64)
        {
            return Ok(None);
        }
        let mut body = vec![0; h.body_len as usize];
        self.io.read_at(&mut body, at + FRAME_HEADER_LEN as u64)?;
        Ok(h.body_ok(&body).then_some((h, body)))
    }

    /// Sets the state to what `first` and the log after it say. Returns `false`
    /// if the segment has no valid snapshot.
    fn replay(&mut self, first: &SegmentHeader, key: u32) -> Result<bool> {
        let Some((snapshot, body)) = self.read_snapshot(first, key)? else {
            return Ok(false);
        };
        let mut cursor = None;
        self.st.leases.clear();
        self.st.due.clear();
        self.st.segments.clear();
        self.st.free.clear();
        self.st.freed.clear();
        self.st.lost_track = None;
        let parsed = read_ops(&body, |op| match op {
            Op::Cursor(c) => cursor = Some(c),
            Op::Lease(id, lease) => self.set_lease(id, lease),
            _ => {}
        });
        let (Some(cursor), Some(())) = (cursor, parsed) else { return Ok(false) };
        if cursor.id > snapshot.first_id {
            return Ok(false);
        }
        self.st.cursor = cursor;
        self.st.next_id = snapshot.first_id;
        self.st.tail = Tail {
            seq: first.seq,
            slot: first.slot,
            slots: first.slots,
            off: SEGMENT_HEADER_LEN as u64 + snapshot.frame_len(),
            crc: snapshot.crc,
            last: SEGMENT_HEADER_LEN as u64,
            key,
            first_id: snapshot.first_id,
            synced: 0,
            sealed: None,
        };
        self.follow(true)?;
        Ok(true)
    }

    /// Takes the consumers' state from the snapshot that starts the tail segment.
    /// It is right, whatever damage recovery has seen on the way there.
    fn take_stock(&mut self, tail: Next) -> Result<()> {
        let Some((header, key)) = self.read_segment_header(tail.slot)? else { return Ok(()) };
        let Some((_, body)) = self.read_snapshot(&header, key)? else { return Ok(()) };
        self.st.lost_track = None;
        self.st.leases.clear();
        self.st.due.clear();
        let _ = read_ops(&body, |op| match op {
            Op::Cursor(c) if c.id <= self.st.next_id => self.set_cursor(c),
            Op::Lease(id, lease) => self.set_lease(id, lease),
            _ => {}
        });
        Ok(())
    }

    /// Leases out again what a damaged frame may have handed out, with a lease
    /// that is over. It could also have been popped or acknowledged, but losing
    /// a message is worse than delivering it twice.
    fn bring_back(&mut self, mut lost: LostTrack, found: &Found) -> Result<()> {
        // Without a later frame that moves the cursor, the last message that a
        // later frame mentions at all was handed out.
        let mut cursor = self.st.cursor;
        let mentioned =
            self.st.leases.last_key_value().map(|(&id, _)| id).max(lost.acked.last().copied());
        if let Some(id) = mentioned.filter(|&id| lost.open && id >= cursor.id) {
            lost.gaps.push((cursor, id + 1));
        }
        // Segments behind the cursor may be needed once more.
        let mut used: BTreeSet<u32> = (0..self.st.slot_count).collect();
        for (_, slot) in &self.st.freed {
            used.remove(slot);
        }
        let from = lost.gaps.iter().map(|(c, _)| c.seg).min().unwrap_or(cursor.seg);
        for (&seq, (h, key)) in found.range(from.min(cursor.seg)..cursor.seg) {
            let mut slots = h.slot..h.slot.saturating_add(h.slots);
            if self.st.segments.contains_key(&seq) || slots.any(|slot| used.contains(&slot)) {
                continue;
            }
            let (slot, slots, first_id) = (h.slot, h.slots, h.first_id);
            let segment = Segment { slot, slots, key: *key, first_id, leased: 0 };
            self.st.segments.insert(seq, segment);
            self.st.freed.retain(|&(_, s)| s < slot || s - slot >= slots);
        }

        let mut back = BTreeMap::new();
        for (mut c, to) in lost.gaps {
            let moves = to > cursor.id;
            while c.id < to {
                let mut next = c;
                match self.read_next(&mut next) {
                    Ok(Some((_, lease))) => {
                        back.insert(c.id, lease);
                    }
                    Ok(None) => break,
                    // Reading them will report the damage.
                    Err(Error::Corrupt { .. }) => {
                        next = self.past_damage(next)?;
                        // No more than fit there, whatever a crafted file says.
                        let room = self.st.segments.get(&c.seg).map_or(1, |s| s.slots);
                        let room = self.capacity(room) / RECORD_HEADER_LEN as u64;
                        let mut end = next.id.min(c.id + room);
                        if !moves {
                            end = end.min(to);
                        }
                        // No frame starts at an odd offset.
                        let lease = Lease {
                            seg: c.seg,
                            frame: c.frame | 1,
                            rec: c.rec,
                            attempts: 1,
                            deadline_ms: 0,
                        };
                        back.extend((c.id..end).map(|id| (id, lease)));
                    }
                    Err(e) => return Err(e),
                }
                // Damage without messages in it moves the place, but not the id.
                if (next.seg, next.frame, next.rec) <= (c.seg, c.frame, c.rec) || next.id < c.id {
                    break;
                }
                c = next;
            }
            if moves {
                cursor = c;
            }
        }
        back.retain(|id, _| !self.st.leases.contains_key(id) && !lost.acked.contains(id));
        if !back.is_empty() || cursor != self.st.cursor {
            let mut buf = vec![0; FRAME_HEADER_LEN];
            put_leases(&mut buf, back.iter().map(|(&id, l)| (id, l)));
            self.put_move(&mut buf, &cursor);
            self.commit_control(buf, false)?;
        }
        let done: Vec<u64> = self
            .st
            .segments
            .range(..self.st.cursor.seg)
            .filter(|(_, s)| s.leased == 0)
            .map(|(&seq, _)| seq)
            .collect();
        done.into_iter().for_each(|seq| self.release_segment(seq));
        Ok(())
    }

    /// Continues after a bad frame at the tail if there is proof that this is
    /// damage: something that was on disk once and isn't any more. The bad part
    /// stays in the log, so that a consumer who gets there is told.
    fn step_over_damage(&mut self, found: &mut Found) -> Result<bool> {
        let tail = &self.st.tail;
        let (seq, slot, slots, key, at, from) = match tail.sealed {
            None => (tail.seq, tail.slot, tail.slots, tail.key, tail.off, tail.off + 1),
            Some(next) => {
                let start = SEGMENT_HEADER_LEN as u64;
                let key = self.header_after(next).key(self.uuid);
                (next.seq, next.slot, next.slots, key, start, start)
            }
        };
        let rest = self.read_segment(slot, from, self.capacity(slots))?;
        // Older frames can lie behind the damage, from a log that was cut off.
        let next_id = self.st.next_id;
        let frames: Vec<_> = valid_frames(&rest, from, key).collect();
        let link = found.get(&(seq + 1)).map(|(h, _)| h.link);
        let frames = before_end(&frames, link).iter().copied();
        let mut later = frames.filter(|(_, h)| h.first_id >= next_id).peekable();
        let Some(&(off, first)) = later.peek() else {
            // Nothing is left of the rest of the segment. Go on in the next.
            let Some((_, &(h, _))) = found.range(seq + 1..).next() else { return Ok(false) };
            if h.first_id < next_id || !self.on_disk(found, seq)? {
                return Ok(false);
            }
            self.st.tail.sealed = Some(Next { seq: h.seq, slot: h.slot, slots: h.slots });
            self.st.tail.crc = h.link;
            self.st.next_id = h.first_id;
            self.st.lost_track.get_or_insert_default().open = true;
            return Ok(true);
        };
        let damage = later.any(|(_, h)| u64::from(h.synced) > at) || self.on_disk(found, seq)?;
        if !damage {
            return Ok(false);
        }
        match tail.sealed {
            None => (self.st.tail.off, self.st.tail.crc) = (off, first.prev),
            Some(next) => {
                if let Entry::Vacant(entry) = found.entry(seq) {
                    // The header itself is damaged, but nothing in it is lost.
                    let header = self.header_after(next);
                    self.io.write_at(&header.encode(self.uuid), self.base(slot))?;
                    entry.insert((header, key));
                }
                self.enter(next, Start { off, crc: first.prev, key });
            }
        }
        self.st.next_id = first.first_id;
        self.st.lost_track.get_or_insert_default().open = true;
        Ok(true)
    }

    /// The header that the segment after the sealed tail has, or should have.
    fn header_after(&self, next: Next) -> SegmentHeader {
        SegmentHeader {
            seq: next.seq,
            slot: next.slot,
            slots: next.slots,
            check_from: self.gate.durable().0.clamp(1, self.st.tail.seq.max(1)),
            link: self.st.tail.crc,
            first_id: self.st.next_id,
        }
    }

    /// Whether anything written later shows that segment `seq` was completely on
    /// disk at some time.
    fn on_disk(&self, found: &Found, seq: u64) -> Result<bool> {
        let later = || found.range(seq + 1..).map(|(_, entry)| entry);
        if later().any(|(h, _)| h.check_from > seq) {
            return Ok(true);
        }
        for (h, crc) in later() {
            let from = SEGMENT_HEADER_LEN as u64;
            let segment = self.read_segment(h.slot, from, self.capacity(h.slots))?;
            let mut frames = valid_frames(&segment, from, *crc);
            if frames.any(|(_, h)| h.synced > 0) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Finds the first segment before the tail, but not before `from`, that the
    /// state needs and whose way to the disk was cut short.
    fn first_torn(&self, found: &Found, from: u64) -> Result<Option<u64>> {
        let cursor = self.st.cursor.seg;
        let leased: BTreeSet<u64> = self.st.leases.values().map(|l| l.seg).collect();
        for &seq in leased.range(from..).take_while(|&&seq| seq < cursor) {
            if self.end_of(found, seq)? == End::Torn {
                return Ok(Some(seq));
            }
        }
        // From the cursor on, messages must follow each other without a gap.
        // Segments without any may be missing.
        let mut seq = cursor;
        if from > cursor {
            seq = found.range(from..).next().map_or(from, |(&seq, _)| seq);
        }
        while seq < self.st.tail.seq {
            let next = found.range(seq + 1..).next();
            let (&next_seq, (next, _)) = next.expect("the tail is there");
            let first_id = found.get(&seq).map(|(h, _)| h.first_id);
            if seq > cursor && first_id == Some(next.first_id) {
                // It never held messages, so it may be half overwritten.
                seq = next_seq;
                continue;
            }
            match self.end_of(found, seq)? {
                End::Torn => return Ok(Some(seq)),
                End::Whole { next_id }
                    if next.first_id != next_id && !self.on_disk(found, seq + 1)? =>
                {
                    return Ok(Some(seq + 1));
                }
                _ => {}
            }
            seq = next_seq;
        }
        Ok(None)
    }

    fn end_of(&self, found: &Found, seq: u64) -> Result<End> {
        let mut at = SEGMENT_HEADER_LEN as u64;
        let mut damage = false;
        if let Some((header, crc)) = found.get(&seq) {
            let segment = self.read_segment(header.slot, at, self.capacity(header.slots))?;
            let mut prev = *crc;
            for (off, h) in valid_frames(&segment, at, *crc) {
                if off != at || h.prev != prev {
                    break;
                }
                if h.flags & FLAG_END != 0 {
                    return Ok(End::Whole { next_id: h.first_id });
                }
                (at, prev) = (off + h.frame_len(), h.crc);
            }
            let rest = segment.get((at + 1) as usize - SEGMENT_HEADER_LEN..).unwrap_or(&[]);
            damage = valid_frames(rest, at + 1, *crc).any(|(_, h)| u64::from(h.synced) > at);
        }
        Ok(if damage || self.on_disk(found, seq)? { End::Damaged } else { End::Torn })
    }

    /// Rebuilds the state from the file, and delivers again what damage may have
    /// taken from consumers.
    fn recover(&mut self) -> Result<()> {
        self.recovering = true;
        let found = self.rebuild();
        self.recovering = false;
        let found = found?;
        match self.st.lost_track.take() {
            Some(lost) => self.bring_back(lost, &found),
            None => Ok(()),
        }
    }

    /// Rebuilds the state from the file. Returns the segments in it.
    fn rebuild(&mut self) -> Result<Found> {
        self.file_len = self.io.len()?;
        let data = self.file_len.saturating_sub(DATA_START);
        let slot_count = u32::try_from(data.div_ceil(self.segment_size))
            .map_err(|_| Error::Corrupt { what: "file size", offset: 0 })?;
        let mut found = BTreeMap::new();
        for slot in 0..slot_count {
            if let Some((h, crc)) = self.read_segment_header(slot)? {
                found.insert(h.seq, (h, crc));
            }
        }
        let Some((_, (newest, _))) = found.last_key_value() else {
            // Creation writes the superblock and the first segment together, so
            // a crash can leave the first without the second.
            if !holds_nothing(&*self.io)? {
                return Err(Error::Corrupt { what: "segment header", offset: DATA_START });
            }
            self.st = State::empty();
            self.create(None)?;
            return Ok(found);
        };

        // Start from the newest segment that can be trusted. Segments from its
        // `check_from` on may not have been on disk when it was written, so if
        // the state it leads to needs one of them, that one must be complete.
        // If it isn't, the log ends there, whatever was written later.
        let newest = newest.seq;
        let mut start = newest;
        let mut strict = true;
        loop {
            let (header, key) = found[&start];
            self.st.slot_count = slot_count;
            let mut below = start;
            if self.replay(&header, key)? {
                while self.step_over_damage(&mut found)? {
                    self.follow(true)?;
                }
                if self.st.tail.synced > 0 {
                    // Then so was everything before the tail segment.
                    self.gate.raise((self.st.tail.seq, self.st.tail.synced.into()));
                    break;
                }
                self.gate.raise((header.check_from, 0));
                match self.first_torn(&found, header.check_from)? {
                    Some(torn) if strict => below = start.min(torn + 1),
                    _ => break,
                }
            }
            start = match found.range(..below).next_back() {
                Some((&seq, _)) => seq,
                // Losing power doesn't lead here, only damage. So take the best
                // there is, and let reading report what is missing.
                None if strict => {
                    strict = false;
                    newest
                }
                None => {
                    return Err(Error::Corrupt { what: "segment table", offset: DATA_START });
                }
            };
        }
        self.gate.rewind(self.tail());

        // Whatever lies past the end of the log must never count again, not even
        // after a power loss that leaves a mix of old and new bytes there. That
        // goes for a torn frame at the tail and for later segments that were
        // started but whose way here did not reach the disk.
        let tail_seq = self.st.tail.seq;
        let mut stale: Vec<u64> =
            found.range(tail_seq + 1..).map(|(_, (h, _))| self.base(h.slot)).collect();
        if self.st.tail.sealed.is_none() {
            let at = self.base(self.st.tail.slot) + self.st.tail.off;
            let mut head = [0; FRAME_HEADER_LEN];
            self.io.read_at(&mut head, at)?;
            if head.iter().any(|&b| b != 0) {
                stale.push(at);
            }
        }
        if !stale.is_empty() {
            for at in stale {
                self.io.write_at(&[0; FRAME_HEADER_LEN], at)?;
            }
            self.gate.sync_now(&*self.io)?;
            self.cut = true;
        }

        // Work out from scratch which slots are in use. If a segment that should
        // be there isn't, reading from it will report that.
        let mut leased: BTreeMap<u64, u32> = BTreeMap::new();
        for lease in self.st.leases.values() {
            *leased.entry(lease.seg).or_default() += 1;
        }
        self.st.segments.clear();
        let mut used = BTreeSet::new();
        let mut present = found.range(..=tail_seq).peekable();
        while let Some((&seq, (h, key))) = present.next() {
            let count = leased.get(&seq).copied().unwrap_or(0);
            // The other handles don't count a segment without messages either.
            let next_id = present.peek().map(|(_, (next, _))| next.first_id);
            let empty = seq > self.st.cursor.seg && next_id == Some(h.first_id);
            if (seq < self.st.cursor.seg || empty) && count == 0 {
                continue;
            }
            for slot in h.slot..h.slot.saturating_add(h.slots) {
                if !used.insert(slot) {
                    return Err(Error::Corrupt { what: "slot table", offset: self.base(slot) });
                }
            }
            let segment = Segment {
                slot: h.slot,
                slots: h.slots,
                key: *key,
                first_id: h.first_id,
                leased: count,
            };
            self.st.segments.insert(seq, segment);
            // The file may end before the segment does.
            self.st.slot_count = self.st.slot_count.max(h.slot.saturating_add(h.slots));
        }
        if let Some(n) = self.st.tail.sealed {
            used.extend(n.slot..n.slot.saturating_add(n.slots));
        }
        let proof = self.tail();
        self.st.freed =
            (0..self.st.slot_count).filter(|s| !used.contains(s)).map(|s| (proof, s)).collect();
        self.live = Chunk::default();
        self.redo = Chunk::default();
        Ok(found)
    }
}

/// The segment headers in a file, with their checksums, by sequence number.
type Found = BTreeMap<u64, (SegmentHeader, u32)>;

/// How a segment before the tail ends.
#[derive(Debug, PartialEq, Eq)]
enum End {
    /// In an END frame, after an unbroken chain; the next message has this id.
    Whole { next_id: u64 },
    /// The chain is broken, but it was on disk in one piece once.
    Damaged,
    /// The chain is broken because power was lost before all of it was on disk.
    Torn,
}

/// Finds frames with correct checksums, whether or not they form a chain, in
/// bytes that start at offset `start` of a segment.
fn valid_frames(bytes: &[u8], start: u64, key: u32) -> impl Iterator<Item = (u64, FrameHeader)> {
    let mut off = start.next_multiple_of(ALIGN as u64);
    std::iter::from_fn(move || {
        while let Some(rest) = bytes.get((off - start) as usize..) {
            if rest.len() < FRAME_HEADER_LEN {
                break;
            }
            let here = off;
            off += ALIGN as u64;
            if rest[..4] == [0; 4] {
                continue;
            }
            let place = Place { segment: key, off: here };
            let Some(h) = FrameHeader::decode(rest, place) else { continue };
            let body = rest[FRAME_HEADER_LEN..].get(..h.body_len as usize);
            if body.is_some_and(|body| h.body_ok(body)) {
                off = here + h.frame_len();
                return Some((here, h));
            }
        }
        None
    })
}

/// Leaves out what lies behind the END frame that the next segment names: it is
/// from a log that was cut off there.
fn before_end(frames: &[(u64, FrameHeader)], link: Option<u32>) -> &[(u64, FrameHeader)] {
    let end = frames.iter().position(|(_, h)| h.flags & FLAG_END != 0 && Some(h.crc) == link);
    end.map_or(frames, |end| &frames[..=end])
}

/// Where the log goes on after a segment's header and snapshot.
struct Start {
    off: u64,
    crc: u32,
    key: u32,
}

impl Chunk {
    fn fill(&mut self, io: &impl Storage, base: u64, seg: u64, off: u64, len: u64) -> Result<()> {
        self.len = 0;
        self.checked = None;
        let len = if len > READ_AHEAD {
            // Don't take a length from a damaged file at its word.
            len.min(io.len()?.saturating_sub(base + off))
        } else {
            len
        } as usize;
        match Arc::get_mut(&mut self.buf) {
            // Reuse the allocation unless a message still points into it, or it
            // once grew for a frame much larger than usual.
            Some(buf) if buf.len() >= len && buf.len() <= len.max(READ_AHEAD as usize) * 4 => {}
            _ => self.buf = Arc::new(vec![0; len.max(4096)]),
        }
        let buf = Arc::get_mut(&mut self.buf).expect("not shared");
        let n = io.read_at(&mut buf[..len], base + off)?;
        (self.seg, self.start, self.len) = (seg, off, n as u64);
        Ok(())
    }
}

/// Messages encoded for one commit.
pub(crate) struct Batch {
    buf: Vec<u8>,
    count: u32,
    body_crc: u32,
    times: bool,
}

thread_local! {
    /// The buffer of this thread's last batch.
    static SPARE: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

impl Batch {
    /// Encodes messages given as kind, payload and, if `times`, a timestamp.
    pub fn encode<'a>(
        messages: impl Iterator<Item = (u32, u64, &'a [u8])>,
        times: bool,
    ) -> Result<Self> {
        let mut buf = SPARE.take();
        buf.clear();
        buf.resize(FRAME_HEADER_LEN, 0);
        let mut count = 0u32;
        for (kind, time_ms, payload) in messages {
            if buf.len() + payload.len() > (u32::MAX - (1 << 20)) as usize {
                return Err(Error::TooLarge);
            }
            put_record(&mut buf, kind, times.then_some(time_ms), payload);
            count = count.checked_add(1).ok_or(Error::TooLarge)?;
        }
        let body_crc = crc32fast::hash(&buf[FRAME_HEADER_LEN..]);
        Ok(Batch { buf, count, body_crc, times })
    }

    pub fn count(&self) -> u32 {
        self.count
    }
}

impl Drop for Batch {
    fn drop(&mut self) {
        // Not for ever, in case it was a huge one.
        if self.buf.capacity() <= 4 << 20 {
            // Fails while the thread ends.
            let _ = SPARE.try_with(|spare| spare.set(std::mem::take(&mut self.buf)));
        }
    }
}
