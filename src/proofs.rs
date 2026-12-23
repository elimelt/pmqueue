//! What must be true of the encoding in `format`, for all values.
//!
//! Each function states one property of its arguments. They are used three
//! times: Kani proves them for every possible argument (`cargo kani -Z stubbing`,
//! in CI), proptest tries random ones (`cargo test`), and the fuzzer searches for
//! a bad one (`fuzz/fuzz_targets/decode.rs`).

use crate::format::*;

/// Anything can be decoded without a panic, and only valid sizes come out.
pub(crate) fn superblock_from_anything(b: &[u8; SUPERBLOCK_LEN]) {
    match Superblock::decode(b) {
        Ok(sb) => {
            assert!(b[..8] == MAGIC);
            assert!(sb.segment_size >= 4096 && sb.segment_size <= 1 << 30);
            assert!(sb.segment_size.is_multiple_of(4096));
        }
        // Dropping it would drag all of `io::Error` into the proof.
        Err(e) => std::mem::forget(e),
    }
}

/// What was encoded is decoded again, unless the segment size is not allowed.
pub(crate) fn superblock_round_trip(sb: Superblock) {
    match Superblock::decode(&sb.encode()) {
        Ok(back) => assert!(back == sb && valid_segment_size(sb.segment_size)),
        Err(e) => {
            std::mem::forget(e);
            assert!(!valid_segment_size(sb.segment_size));
        }
    }
}

pub(crate) fn segment_header_from_anything(b: &[u8], uuid: u64, slot: u32) {
    if let Some(h) = SegmentHeader::decode(b, uuid, slot) {
        assert!(b.len() >= SEGMENT_HEADER_LEN);
        assert!(h.slot == slot && h.slots > 0);
    }
}

/// The header is valid in its own file and slot, and nowhere else.
pub(crate) fn segment_header_round_trip(h: SegmentHeader, uuid: u64, uuid2: u64, slot2: u32) {
    let b = h.encode(uuid);
    let back = SegmentHeader::decode(&b, uuid, h.slot);
    assert!(back == if h.slots > 0 { Some(h) } else { None });
    if uuid2 != uuid || slot2 != h.slot {
        assert!(SegmentHeader::decode(&b, uuid2, slot2).is_none());
    }
}

/// Whatever the bytes are, code that uses an accepted header can rely on this.
pub(crate) fn frame_header_from_anything(b: &[u8], place: Place) {
    if let Some(h) = FrameHeader::decode(b, place) {
        assert!(b.len() >= FRAME_HEADER_LEN);
        assert!(h.crc != 0);
        assert!(h.ctl_len <= h.body_len);
        assert!(h.flags & !(FLAG_SNAPSHOT | FLAG_END | FLAG_TIMES) == 0);
        assert!(h.time_ms < 1 << 48);
        frame_len_is_enough(h);
    }
}

pub(crate) fn frame_header_round_trip(h: FrameHeader, place: Place) {
    let mut b = [0; FRAME_HEADER_LEN];
    let crc = h.encode_into(&mut b, place);
    assert!(crc != 0);
    let known = h.flags & !(FLAG_SNAPSHOT | FLAG_END | FLAG_TIMES) == 0;
    let want = FrameHeader { crc, time_ms: h.time_ms & ((1 << 48) - 1), ..h };
    let accepted = known && h.ctl_len <= h.body_len;
    assert!(FrameHeader::decode(&b, place) == if accepted { Some(want) } else { None });
}

/// A frame has room for its header and body, starts the next one at a multiple
/// of 8, and wastes nothing. Its length never overflows.
pub(crate) fn frame_len_is_enough(h: FrameHeader) {
    let needed = FRAME_HEADER_LEN as u64 + u64::from(h.body_len);
    let len = h.frame_len();
    assert!(len >= needed && len - needed < ALIGN as u64);
    assert!(len.is_multiple_of(ALIGN as u64));
}

/// Reading operations doesn't panic. Each step gets shorter by 5 bytes or more, so
/// it ends. And it doesn't find more operations than there is room for.
pub(crate) fn op_from_anything(b: &[u8]) {
    let mut taken = 0;
    let rest = read_op(b, &mut |op| {
        taken += match op {
            Op::Cursor(_) => CURSOR_LEN,
            Op::Lease(..) => LEASE_ENTRY_LEN,
            Op::Ack(_) => 8,
            Op::Next(_) => 17,
            Op::Taken(_) => 5,
        };
    });
    if let Some(rest) = rest {
        assert!(rest.len() + 5 <= b.len());
        assert!(rest.len() + taken <= b.len());
    }
}

/// The same step by step to the end.
pub(crate) fn ops_from_anything(b: &[u8]) {
    let mut found = 0;
    let done = read_ops(b, |_| found += 1);
    let (mut rest, mut again) = (b, 0);
    while !rest.is_empty() {
        op_from_anything(rest);
        match read_op(rest, &mut |_| again += 1) {
            Some(r) => rest = r,
            None => break,
        }
    }
    assert!(found == again && done.is_some() == rest.is_empty());
}

/// An operation is decoded as it was encoded, and any part of it is refused.
pub(crate) fn op_round_trip(op: Op, cut: usize) {
    let mut b = Vec::with_capacity(64);
    match &op {
        Op::Cursor(c) => put_cursor(&mut b, c),
        Op::Lease(id, l) => put_leases(&mut b, std::iter::once((*id, l))),
        Op::Ack(id) => put_acks(&mut b, &[*id]),
        Op::Next(n) => put_next(&mut b, n),
        Op::Taken(n) => put_taken(&mut b, *n),
    }
    let mut found = None;
    assert!(read_ops(&b, |op| found = Some(op)).is_some());
    assert!(found == Some(op));
    if 0 < cut && cut < b.len() {
        assert!(read_ops(&b[..cut], |_| panic!("part of an operation")).is_none());
    }
}

/// A record that is found lies inside the section, wherever it is looked for.
pub(crate) fn record_from_anything(section: &[u8], rec: usize, frame: &FrameHeader) {
    if let Some(r) = read_record(section, rec, frame) {
        let times = frame.flags & FLAG_TIMES != 0;
        assert!(r.start == rec + RECORD_HEADER_LEN + if times { 8 } else { 0 });
        assert!(r.start <= r.end && r.end <= section.len());
    }
}

/// A record is decoded as it was encoded, and not at all if its end is missing.
pub(crate) fn record_round_trip(
    kind: u32,
    time_ms: u64,
    payload: &[u8],
    before: usize,
    frame: &FrameHeader,
) {
    let times = frame.flags & FLAG_TIMES != 0;
    // Only one allocation, which is easier on the model checker.
    let mut section = Vec::with_capacity(before + RECORD_HEADER_LEN + 8 + payload.len());
    section.resize(before, 0);
    put_record(&mut section, kind, times.then_some(time_ms), payload);
    let r = read_record(&section, before, frame).unwrap();
    assert!(r.kind == kind && r.time_ms == if times { time_ms } else { frame.time_ms });
    assert!(r.end == section.len() && section[r.start..r.end] == *payload);
    assert!(read_record(&section[..section.len() - 1], before, frame).is_none());
}

/// The proofs. Where a harness says "any", it is each value of the type.
///
/// CRC-32 is too much for the model checker, and crc32fast is not what is to be
/// proved. Two functions stand in for it:
///
/// - `any_hash` returns whatever it likes, each time. What holds with it holds
///   with any checksum, right or wrong, so this assumes nothing.
/// - `simple_hash` is an ordinary function of the bytes. That what was encoded is
///   accepted can only be shown with a checksum that gives the same result
///   twice. The proof is for this one. That it carries over to CRC-32 rests on
///   `format` doing nothing with a checksum but store and compare it.
#[cfg(kani)]
mod harnesses {
    use super::*;

    fn any_hash(_: &[u8]) -> u32 {
        kani::any()
    }

    fn simple_hash(b: &[u8]) -> u32 {
        let mut h = b.len() as u32;
        let mut i = 0;
        while i < b.len() {
            h = h.rotate_left(5) ^ u32::from(b[i]);
            i += 1;
        }
        h
    }

    fn any_place() -> Place {
        Place { segment: kani::any(), off: kani::any() }
    }

    fn any_frame_header() -> FrameHeader {
        FrameHeader {
            crc: kani::any(),
            prev: kani::any(),
            salt: kani::any(),
            synced: kani::any(),
            body_len: kani::any(),
            ctl_len: kani::any(),
            first_id: kani::any(),
            count: kani::any(),
            body_crc: kani::any(),
            time_ms: kani::any(),
            flags: kani::any(),
        }
    }

    /// Any number of bytes up to `N`.
    fn any_len<const N: usize>(b: &[u8; N]) -> &[u8] {
        let len: usize = kani::any();
        kani::assume(len <= N);
        &b[..len]
    }

    /// Any 64 bytes.
    #[kani::proof]
    #[kani::stub(crc32fast::hash, any_hash)]
    #[kani::unwind(66)]
    fn superblock_decodes_anything() {
        superblock_from_anything(&kani::any());
    }

    /// Any segment size and file id.
    #[kani::proof]
    #[kani::stub(crc32fast::hash, simple_hash)]
    #[kani::unwind(66)]
    fn superblock_encodes_and_decodes() {
        superblock_round_trip(Superblock { segment_size: kani::any(), uuid: kani::any() });
    }

    /// Any 0 to 64 bytes, file id and slot.
    #[kani::proof]
    #[kani::stub(crc32fast::hash, any_hash)]
    #[kani::unwind(66)]
    fn segment_header_decodes_anything() {
        let b: [u8; SEGMENT_HEADER_LEN] = kani::any();
        segment_header_from_anything(any_len(&b), kani::any(), kani::any());
    }

    /// Any header, file id and slot.
    #[kani::proof]
    #[kani::stub(crc32fast::hash, simple_hash)]
    #[kani::unwind(66)]
    fn segment_header_encodes_and_decodes() {
        let h = SegmentHeader {
            seq: kani::any(),
            slot: kani::any(),
            slots: kani::any(),
            check_from: kani::any(),
            link: kani::any(),
            first_id: kani::any(),
        };
        segment_header_round_trip(h, kani::any(), kani::any(), kani::any());
    }

    /// Any 0 to 48 bytes, in any place.
    #[kani::proof]
    #[kani::stub(crc32fast::hash, any_hash)]
    #[kani::unwind(66)]
    fn frame_header_decodes_anything() {
        let b: [u8; FRAME_HEADER_LEN] = kani::any();
        frame_header_from_anything(any_len(&b), any_place());
    }

    /// Any header in any place.
    #[kani::proof]
    #[kani::stub(crc32fast::hash, simple_hash)]
    #[kani::unwind(66)]
    fn frame_header_encodes_and_decodes() {
        frame_header_round_trip(any_frame_header(), any_place());
    }

    /// Any header, so any body length up to 4 GiB.
    #[kani::proof]
    fn frame_length_is_enough() {
        frame_len_is_enough(any_frame_header());
    }

    /// One step in any 0 to 48 bytes: a cursor, a NEXT, a TAKEN, a lease, or up to
    /// 5 acknowledgements. A section is read in such steps.
    #[kani::proof]
    #[kani::unwind(7)]
    fn op_decodes_anything() {
        let b: [u8; 48] = kani::any();
        op_from_anything(any_len(&b));
    }

    /// Any cursor, cut off anywhere.
    #[kani::proof]
    #[kani::unwind(6)]
    fn cursor_encodes_and_decodes() {
        let cursor =
            Cursor { seg: kani::any(), frame: kani::any(), rec: kani::any(), id: kani::any() };
        op_round_trip(Op::Cursor(cursor), kani::any());
    }

    /// Any lease, cut off anywhere.
    #[kani::proof]
    #[kani::unwind(6)]
    fn lease_encodes_and_decodes() {
        let lease = Lease {
            seg: kani::any(),
            frame: kani::any(),
            rec: kani::any(),
            attempts: kani::any(),
            deadline_ms: kani::any(),
        };
        op_round_trip(Op::Lease(kani::any(), lease), kani::any());
    }

    /// Any acknowledgement, cut off anywhere.
    #[kani::proof]
    #[kani::unwind(6)]
    fn ack_encodes_and_decodes() {
        op_round_trip(Op::Ack(kani::any()), kani::any());
    }

    /// Any NEXT, cut off anywhere.
    #[kani::proof]
    #[kani::unwind(6)]
    fn next_encodes_and_decodes() {
        let next = Next { seq: kani::any(), slot: kani::any(), slots: kani::any() };
        op_round_trip(Op::Next(next), kani::any());
    }

    /// Any TAKEN, cut off anywhere.
    #[kani::proof]
    #[kani::unwind(6)]
    fn taken_encodes_and_decodes() {
        op_round_trip(Op::Taken(kani::any()), kani::any());
    }

    /// Any 0 to 96 bytes, read at any offset at all.
    #[kani::proof]
    fn record_decodes_anything() {
        let b: [u8; 96] = kani::any();
        record_from_anything(any_len(&b), kani::any(), &any_frame_header());
    }

    /// Any record with a payload of 3 bytes and without a time, after 5 others.
    #[kani::proof]
    #[kani::unwind(28)]
    fn record_encodes_and_decodes() {
        let frame = FrameHeader { flags: 0, ..any_frame_header() };
        record_round_trip(kani::any(), kani::any(), &kani::any::<[u8; 3]>(), 5, &frame);
    }

    /// The same with a time.
    #[kani::proof]
    #[kani::unwind(28)]
    fn record_with_a_time_encodes_and_decodes() {
        let frame = FrameHeader { flags: FLAG_TIMES, ..any_frame_header() };
        record_round_trip(kani::any(), kani::any(), &kani::any::<[u8; 3]>(), 5, &frame);
    }
}

/// The same with random values, and with the real CRC-32.
#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    /// Any number, but often a small one or one at the end of the range.
    fn number() -> impl Strategy<Value = u64> {
        prop_oneof![any::<u64>(), 0..100u64, (0..100u64).prop_map(|n| u64::MAX - n)]
    }

    fn small() -> impl Strategy<Value = u32> {
        prop_oneof![any::<u32>(), 0..100u32, (0..100u32).prop_map(|n| u32::MAX - n)]
    }

    prop_compose! {
        fn frame_header()(
            a in (small(), small(), small(), small(), small(), small()),
            b in (number(), small(), small(), number()),
            flags in prop_oneof![any::<u16>(), 0..9u16],
        ) -> FrameHeader {
            FrameHeader {
                crc: a.0,
                prev: a.1,
                salt: a.2,
                synced: a.3,
                body_len: a.4,
                ctl_len: a.5,
                first_id: b.0,
                count: b.1,
                body_crc: b.2,
                time_ms: b.3,
                flags,
            }
        }
    }

    fn place() -> impl Strategy<Value = Place> {
        (small(), number()).prop_map(|(segment, off)| Place { segment, off })
    }

    fn op() -> impl Strategy<Value = Op> {
        (0..5, number(), number(), number(), number(), small(), small()).prop_map(
            |(which, a, b, c, d, e, f)| match which {
                0 => Op::Cursor(Cursor { seg: a, frame: b, rec: e, id: c }),
                1 => Op::Lease(d, Lease { seg: a, frame: b, rec: e, attempts: f, deadline_ms: c }),
                2 => Op::Ack(a),
                3 => Op::Next(Next { seq: a, slot: e, slots: f }),
                _ => Op::Taken(e),
            },
        )
    }

    /// Operations with a few random changes, so that most of it makes sense.
    fn ops_bytes() -> impl Strategy<Value = Vec<u8>> {
        (prop::collection::vec(op(), 0..6), prop::collection::vec(any::<(usize, u8)>(), 0..3))
            .prop_map(|(ops, changes)| {
                let mut b = Vec::new();
                for op in &ops {
                    match op {
                        Op::Cursor(c) => put_cursor(&mut b, c),
                        Op::Lease(id, l) => put_leases(&mut b, [(*id, l); 2].into_iter()),
                        Op::Ack(id) => put_acks(&mut b, &[*id; 3]),
                        Op::Next(n) => put_next(&mut b, n),
                        Op::Taken(n) => put_taken(&mut b, *n),
                    }
                }
                for (at, byte) in changes.into_iter().filter(|_| !ops.is_empty()) {
                    let at = at % b.len();
                    b[at] = byte;
                }
                b
            })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(5000))]

        #[test]
        fn superblock(b: [u8; 32], size in small(), pages in 0..=1u32 << 18, uuid in number()) {
            let mut whole = [0; SUPERBLOCK_LEN];
            whole[..32].copy_from_slice(&b);
            superblock_from_anything(&whole);
            for segment_size in [size, pages * 4096] {
                let sb = Superblock { segment_size, uuid };
                superblock_round_trip(sb);
                let mut bytes = sb.encode();
                bytes[usize::from(b[0]) % SUPERBLOCK_LEN] ^= b[1];
                superblock_from_anything(&bytes);
            }
        }

        #[test]
        fn segment_header(
            a in (number(), small(), small(), number(), small(), number()),
            other in (number(), number(), small()),
            b in prop::collection::vec(any::<u8>(), 0..80),
        ) {
            segment_header_from_anything(&b, other.0, other.2);
            let h = SegmentHeader {
                seq: a.0, slot: a.1, slots: a.2, check_from: a.3, link: a.4, first_id: a.5,
            };
            segment_header_round_trip(h, other.0, other.1, other.2);
            segment_header_round_trip(SegmentHeader { slots: 0, ..h }, other.0, other.1, other.2);
        }

        #[test]
        fn frame_headers(h in frame_header(), p in place(), b in prop::collection::vec(any::<u8>(), 0..60)) {
            frame_header_from_anything(&b, p);
            frame_header_round_trip(h, p);
            let h = FrameHeader { ctl_len: h.ctl_len.min(h.body_len), flags: h.flags & 7, ..h };
            frame_header_round_trip(h, p);
            let mut encoded = [0; FRAME_HEADER_LEN];
            h.encode_into(&mut encoded, p);
            frame_header_from_anything(&encoded, p);
            frame_len_is_enough(h);
        }

        #[test]
        fn ops(op in op(), cut in 0..64usize, b in ops_bytes(), junk: [u8; 32]) {
            op_round_trip(op, cut);
            ops_from_anything(&b);
            ops_from_anything(&junk);
        }

        #[test]
        fn records(
            h in frame_header(),
            section in prop::collection::vec(prop_oneof![Just(0), any::<u8>()], 0..96),
            rec in prop_oneof![any::<usize>(), 0..100usize],
            message in (small(), number(), prop::collection::vec(any::<u8>(), 0..40), 0..20usize),
        ) {
            record_from_anything(&section, rec, &h);
            let (kind, time_ms, payload, before) = message;
            record_round_trip(kind, time_ms, &payload, before, &h);
        }
    }
}
