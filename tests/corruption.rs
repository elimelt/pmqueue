//! Damaged files. Whatever is wrong with a file, the queue may say so or lose
//! messages, but it must not panic, hang or make messages up.

mod common;

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::time::Duration;

use common::{Rng, Temp, fast, must_finish, must_finish_within};
use pmqueue::{Durability, Error, Options, Queue};

const LONG: Duration = Duration::from_secs(600);
const SEGMENT: u32 = 4096;

/// Kind and payload of every message pushed, by id.
type Sent = BTreeMap<u64, (u32, Vec<u8>)>;

/// Makes a file with a history: messages of many sizes, batches, some popped,
/// some acknowledged, some still claimed.
fn make_queue(path: &Path, rng: &mut Rng) -> Sent {
    let queue = fast().segment_size(SEGMENT).open(path).unwrap();
    let mut sent = Sent::new();
    for _ in 0..30 + rng.below(60) {
        match rng.below(10) {
            0..5 => {
                let len = [0, 20, 300, 3000, 9000][rng.below(5)];
                let message = (rng.next() as u32, rng.bytes(len));
                let new = pmqueue::NewMessage::new(&message.1).kind(message.0);
                sent.insert(queue.push(new).unwrap(), message);
            }
            5 => {
                let batch: Vec<_> = (0..rng.below(20)).map(|_| (0, rng.bytes(100))).collect();
                let ids = queue.push_batch(batch.iter().map(|(_, p)| p)).unwrap();
                sent.extend(ids.zip(batch));
            }
            6 => drop(queue.pop().unwrap()),
            7 => drop(queue.claim(LONG).unwrap()),
            8 => drop(queue.claim(LONG).unwrap().map(|d| d.into_parts())),
            _ => drop(queue.claim(LONG).unwrap().map(|d| d.ack())),
        }
    }
    if rng.below(2) == 0 {
        // So that recovery trusts the older segments and damage shows up later.
        queue.sync().unwrap();
        queue.push(&[]).unwrap();
        sent.insert(*sent.last_key_value().unwrap().0 + 1, (0, vec![]));
    }
    sent
}

/// Takes everything that can still be had, skipping what is damaged, and
/// checks it against what was sent. Returns how many messages there were.
fn drain_and_check(queue: &Queue, sent: &Sent) -> usize {
    let (mut seen, mut skips) = (0, 0);
    loop {
        let result = if seen % 2 == 0 {
            queue.pop()
        } else {
            queue.claim(LONG).map(|d| d.map(|d| d.into_parts().0))
        };
        match result {
            Ok(None) => return seen,
            Ok(Some(m)) => {
                let (kind, payload) = &sent[&m.id()];
                assert!(m.payload() == payload && m.kind() == *kind, "{m:?} is not what was sent");
                seen += 1;
                assert!(seen <= sent.len(), "more messages than were sent");
            }
            // 0 is fine: what was damaged may not have held a message.
            Err(_) => match queue.skip_damaged() {
                Ok(_) => {
                    skips += 1;
                    assert!(skips <= 1000, "skipping damage gets nowhere");
                }
                Err(_) => return seen,
            },
        }
    }
}

/// Damages many files with `damage` and uses what is left.
fn survives(seeds: std::ops::Range<u64>, damage: fn(&mut Vec<u8>, &mut Rng)) {
    for seed in seeds {
        must_finish(&format!("seed {seed}"), move || {
            let temp = Temp::new();
            let mut rng = Rng::new(seed);
            let sent = make_queue(&temp.path(), &mut rng);
            let good = std::fs::read(temp.path()).unwrap();
            for case in 0..25 {
                println!("seed {seed}, case {case}"); // shown if it fails
                let mut content = good.clone();
                damage(&mut content, &mut rng);
                std::fs::write(temp.path(), &content).unwrap();
                let exclusive = rng.below(2) == 0;
                let Ok(queue) = fast().exclusive(exclusive).open(temp.path()) else { continue };
                let _ = queue.stats().unwrap();
                let _ = queue.verify();
                drain_and_check(&queue, &sent);
                // What is left has to work as a queue, too.
                if queue.push("after").is_ok() {
                    drop(queue);
                    let _ = fast().open(temp.path()).map(|q| q.verify());
                }
            }
        });
    }
}

#[test]
fn flipped_bits_never_cause_a_panic_or_a_wrong_message() {
    survives(0..12, |content, rng| {
        for _ in 0..1 + rng.below(3) {
            let at = rng.below(content.len());
            content[at] ^= 1 << rng.below(8);
        }
    });
}

#[test]
fn overwritten_bytes_never_cause_a_panic_or_a_wrong_message() {
    survives(100..112, |content, rng| {
        let at = rng.below(content.len());
        let len = (1 + rng.below(5000)).min(content.len() - at);
        let junk = if rng.below(2) == 0 { vec![0; len] } else { rng.bytes(len) };
        content[at..at + len].copy_from_slice(&junk);
    });
}

#[test]
fn a_file_cut_off_anywhere_never_causes_a_panic_or_a_wrong_message() {
    survives(200..212, |content, rng| {
        let len = if rng.below(4) == 0 { 200 } else { content.len() };
        content.truncate(rng.below(len));
    });
}

#[test]
fn pages_that_swapped_places_never_cause_a_panic_or_a_wrong_message() {
    survives(300..312, |content, rng| {
        let pages = content.len() / 4096;
        let (from, to) = (rng.below(pages) * 4096, rng.below(pages) * 4096);
        content.copy_within(from..from + 4096, to);
    });
}

#[test]
fn damage_while_the_queue_is_open_never_causes_a_panic_or_a_wrong_message() {
    for seed in 400..500 {
        must_finish(&format!("seed {seed}"), move || {
            println!("seed {seed}");
            let temp = Temp::new();
            let mut rng = Rng::new(seed);
            let sent = make_queue(&temp.path(), &mut rng);
            let queue = fast().open(temp.path()).unwrap();
            for _ in 0..5 {
                let _ = queue.pop();
                let at = rng.below(common::file_len(&temp.path()) as usize);
                let len = 1 + rng.below(50);
                overwrite(&temp.path(), at as u64, &rng.bytes(len));
            }
            let _ = queue.verify();
            drain_and_check(&queue, &sent);
        });
    }
}

// ---- damage in known places ----

fn overwrite(path: &Path, at: u64, bytes: &[u8]) {
    OpenOptions::new().write(true).open(path).unwrap().write_all_at(bytes, at).unwrap();
}

/// Damages the only place in the file that holds these bytes.
fn damage(path: &Path, needle: &[u8]) {
    let content = std::fs::read(path).unwrap();
    let mut found =
        content.windows(needle.len()).enumerate().filter(|(_, w)| *w == needle).map(|(at, _)| at);
    let at = found.next().expect("the bytes are in the file");
    assert_eq!(found.next(), None, "the bytes are there twice");
    overwrite(path, at as u64, &[!needle[0]]);
}

fn numbered(i: u32) -> Vec<u8> {
    format!("message {i:04} ").repeat(20).into_bytes()
}

/// A queue of `n` numbered messages, opened, with those in `bad` damaged.
fn damaged_queue(temp: &Temp, n: u32, bad: &[u32]) -> Queue {
    let queue = fast().segment_size(SEGMENT).open(temp.path()).unwrap();
    for i in 0..n {
        queue.push(&numbered(i)).unwrap();
    }
    for i in bad {
        damage(&temp.path(), &numbered(*i));
    }
    queue
}

fn is_corrupt<T: std::fmt::Debug>(result: Result<T, Error>) {
    assert!(matches!(result, Err(Error::Corrupt { .. })), "{result:?}");
}

#[test]
fn a_damaged_message_is_reported_until_it_is_skipped() {
    let temp = Temp::new();
    let queue = damaged_queue(&temp, 50, &[0, 1, 20]);
    is_corrupt(queue.verify());
    for _ in 0..3 {
        is_corrupt(queue.pop());
        is_corrupt(queue.claim(LONG));
        is_corrupt(queue.pop_batch(5));
        is_corrupt(queue.pop_timeout(LONG));
    }
    assert_eq!(queue.len().unwrap(), 50, "failing to read a message does not lose it");

    assert_eq!(queue.skip_damaged().unwrap(), 2);
    assert_eq!(queue.skip_damaged().unwrap(), 0, "the front is good now");
    for i in 2..20 {
        assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(i));
    }
    is_corrupt(queue.pop());
    is_corrupt(queue.verify());
    assert_eq!(queue.skip_damaged().unwrap(), 1);
    assert_eq!(queue.verify().unwrap(), 29);
    for i in 21..50 {
        assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(i));
    }
    assert!(queue.pop().unwrap().is_none());
}

/// So that somebody can look at that place in the file.
#[test]
fn an_error_says_where_the_damage_is() {
    let temp = Temp::new();
    let queue = damaged_queue(&temp, 40, &[]);
    for i in [2, 20, 39] {
        let content = std::fs::read(temp.path()).unwrap();
        let payload = content.windows(260).position(|w| w == numbered(i)).unwrap() as u64;
        overwrite(&temp.path(), payload, &[0xFF]);
        while queue.pop().is_ok() {}
        let Err(Error::Corrupt { offset, .. }) = queue.pop() else { panic!("no error") };
        // The frame begins with its header and the length and kind of the message.
        assert_eq!(offset, payload - 48 - 8);
        assert_eq!(queue.skip_damaged().unwrap(), 1);
    }
}

#[test]
fn a_damaged_message_that_is_due_again_can_be_skipped() {
    let temp = Temp::new();
    let queue = damaged_queue(&temp, 3, &[]);
    drop(queue.claim_batch(2, LONG).unwrap());
    damage(&temp.path(), &numbered(1));
    assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(0));
    is_corrupt(queue.pop());
    is_corrupt(queue.verify());
    assert_eq!(queue.skip_damaged().unwrap(), 1);
    assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(2));
    assert!(queue.is_empty().unwrap());
}

#[test]
fn a_damaged_old_segment_does_not_keep_a_queue_from_opening() {
    let temp = Temp::new();
    let queue = damaged_queue(&temp, 100, &[5]);
    queue.sync().unwrap();
    // Two more segments, so that recovery doesn't go back that far.
    for i in 100..130 {
        queue.push(&numbered(i)).unwrap();
    }
    drop(queue);
    let queue = fast().open(temp.path()).unwrap();
    for i in 0..5 {
        assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(i));
    }
    is_corrupt(queue.pop());
    assert_eq!(queue.skip_damaged().unwrap(), 1);
    for i in 6..130 {
        assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(i));
    }
}

/// Nothing else is damaged, so nothing else may be lost: `skip_damaged` drops
/// messages "up to the first good one".
#[test]
fn a_damaged_acknowledgement_between_messages_loses_no_messages() {
    let temp = Temp::new();
    let queue = fast().segment_size(1 << 20).open(temp.path()).unwrap();
    queue.push("first").unwrap();
    queue.push(&numbered(1)).unwrap();
    let pop_frame = common::file_len(&temp.path());
    queue.pop().unwrap();
    queue.push(&numbered(2)).unwrap();
    overwrite(&temp.path(), pop_frame + 48, &[0xFF]); // the first byte of its body
    assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(1));
    is_corrupt(queue.pop());
    assert_eq!(queue.skip_damaged().unwrap(), 0, "no message is damaged");
    assert!(queue.pop().unwrap().is_some_and(|m| m.payload() == numbered(2)));
}

/// As above, but the next message is in the next segment. No message is lost,
/// and `skip_damaged` forgets that it found a way on.
#[test]
fn a_damaged_frame_at_the_end_of_a_segment_can_be_skipped() {
    let temp = Temp::new();
    let queue = fast().segment_size(SEGMENT).open(temp.path()).unwrap();
    queue.push("first").unwrap();
    queue.push(&numbered(1)).unwrap();
    let pop_frame = common::file_len(&temp.path());
    queue.pop().unwrap();
    queue.push(&[2; 3500]).unwrap();
    overwrite(&temp.path(), pop_frame + 48, &[0xFF]);
    assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(1));
    is_corrupt(queue.pop());
    assert_eq!(queue.skip_damaged().unwrap(), 0, "no message is damaged");
    assert_eq!(queue.pop().unwrap().unwrap().payload(), [2; 3500]);
}

/// The start of a segment holds no messages either.
#[test]
fn a_damaged_segment_start_loses_no_messages() {
    let temp = Temp::new();
    let queue = damaged_queue(&temp, 30, &[]);
    let snapshot_body = 4096 + u64::from(SEGMENT) + 64 + 48;
    overwrite(&temp.path(), snapshot_body, &[0xFF]);
    let mut got = Vec::new();
    while !queue.is_empty().unwrap() {
        match queue.pop() {
            Ok(message) => got.push(message.unwrap().to_vec()),
            Err(_) => assert!(queue.skip_damaged().unwrap() <= 1),
        }
    }
    assert_eq!(got, (0..30).map(numbered).collect::<Vec<_>>());
}

/// The third segment starts with a damaged frame, and a message in the second
/// is damaged so badly that the way there is lost.
#[test]
fn damage_in_two_segments_in_a_row_can_be_skipped() {
    let temp = Temp::new();
    let queue = damaged_queue(&temp, 60, &[]);
    let segment = |n: u64| 4096 + n * u64::from(SEGMENT);
    overwrite(&temp.path(), segment(1) + 64, &[0xFF; 1000]);
    overwrite(&temp.path(), segment(2) + 64, &[0xFF; 100]);
    let mut got = 0;
    while !queue.is_empty().unwrap() {
        match queue.pop() {
            Ok(message) => got += message.iter().count(),
            Err(_) => assert!(queue.skip_damaged().expect("damage can be skipped") > 0),
        }
    }
    assert!(got >= 30, "only {got} of 60 messages were left");
}

/// Every checksum in such a page is right, but its last frame now leads back to
/// the page itself. Holding the file lock meanwhile, this stops other processes
/// as well. `skip_damaged` can go round in circles in the same way.
#[test]
fn damage_where_no_messages_are_left_does_no_harm() {
    let temp = Temp::new();
    let queue = fast().segment_size(SEGMENT).open(temp.path()).unwrap();
    queue.push_batch(["a", "b"]).unwrap();
    let a = queue.claim(LONG).unwrap().unwrap();
    // Segments 1 to 4 and then some, with no messages in between.
    for _ in 0..250 {
        a.extend(LONG).unwrap();
    }
    let _ = a.into_parts(); // else the drop waits for the thread that hangs
    queue.push("c").unwrap();
    let page = 4096 + 2 * SEGMENT as usize;
    let content = std::fs::read(temp.path()).unwrap();
    overwrite(&temp.path(), (page + 4096) as u64, &content[page..page + 4096]);

    assert_eq!(queue.pop().unwrap().unwrap().payload(), b"b");
    let result = must_finish_within(Duration::from_secs(20), "pop", move || queue.pop());
    assert_eq!(result.unwrap().unwrap().payload(), b"c");
}

/// The same mix-up for messages that are delivered again: at the place where
/// one was, there is now another with a good checksum.
#[test]
fn a_message_delivered_again_is_not_mistaken_for_another() {
    let temp = Temp::new();
    let queue = damaged_queue(&temp, 60, &[]);
    drop(queue.claim_batch(60, LONG).unwrap());
    // Segments 2 and 3 look the same but for the messages in them.
    let page = 4096 + 2 * SEGMENT as usize;
    let content = std::fs::read(temp.path()).unwrap();
    overwrite(&temp.path(), page as u64, &content[page + 4096..page + 2 * 4096]);
    let mut got = 0;
    loop {
        match queue.pop() {
            Ok(None) => break,
            Ok(Some(m)) => {
                assert!(m.payload() == numbered(m.id() as u32 - 1), "{m:?} is another message");
                got += 1;
            }
            Err(_) => assert!(queue.skip_damaged().unwrap() > 0),
        }
    }
    assert!(got >= 30, "only {got} of 60 messages were left");
}

/// Whatever a synced push put on disk is either delivered or missed out loud.
/// The exception is the last frame, which can't be told from an unfinished write.
#[test]
fn damage_to_a_closed_queue_is_never_silent() {
    let temp = Temp::new();
    for (segment, n) in [(1 << 20, 200), (4096, 150)] {
        let path = temp.path().with_extension(segment.to_string());
        let queue = Options::new().segment_size(segment).open(&path).unwrap();
        for i in 0..n {
            queue.push(&numbered(i)).unwrap();
        }
        drop(queue);
        let good = std::fs::read(&path).unwrap();
        let last = numbered(n - 1);
        let last = good.windows(last.len()).position(|w| w == last).unwrap() - 64;
        let mut rng = Rng::new(7);
        for _ in 0..400 {
            let at = rng.below(last);
            let mut content = good.clone();
            content[at] ^= 1 << rng.below(8);
            std::fs::write(&path, &content).unwrap();
            let Ok(queue) = Options::new().ack_durability(Durability::Os).open(&path) else {
                continue; // loud enough
            };
            let (mut seen, mut errors) = (0, 0);
            loop {
                match queue.pop() {
                    Ok(Some(_)) => seen += 1,
                    Ok(None) => break,
                    Err(_) => {
                        errors += 1;
                        queue.skip_damaged().unwrap();
                    }
                }
            }
            assert!(seen == n || errors > 0, "byte {at}: {seen} of {n} and no error");
            assert!(seen + 30 > n, "byte {at}: one bad byte cost {} messages", n - seen);
        }
    }
}

/// Pops everything, stepping over damage. Returns the number of messages and of
/// errors.
fn drain(queue: &Queue) -> (u32, u32) {
    let (mut seen, mut errors) = (0, 0);
    loop {
        match queue.pop() {
            Ok(Some(_)) => seen += 1,
            Ok(None) => return (seen, errors),
            Err(_) => {
                errors += 1;
                assert!(errors < 100);
                queue.skip_damaged().unwrap();
            }
        }
    }
}

#[test]
fn damage_is_noticed_even_if_every_producer_pushed_once_and_exited() {
    let temp = Temp::new();
    for i in 0..100 {
        Queue::open(temp.path()).unwrap().push(&numbered(i)).unwrap();
    }
    damage(&temp.path(), &numbered(3));
    assert_eq!(drain(&Queue::open(temp.path()).unwrap()), (99, 1));
}

#[test]
fn a_handle_that_was_idle_does_not_write_over_what_follows_damage() {
    let temp = Temp::new();
    let busy = Queue::open(temp.path()).unwrap();
    let idle = Queue::open(temp.path()).unwrap();
    for i in 0..100 {
        busy.push(&numbered(i)).unwrap();
    }
    damage(&temp.path(), &numbered(0));
    idle.push("from the idle one").unwrap();
    busy.push("from the busy one").unwrap();
    assert_eq!((idle.len().unwrap(), busy.len().unwrap()), (102, 102));
    drop((idle, busy));
    assert_eq!(drain(&Queue::open(temp.path()).unwrap()), (101, 1));
}

#[test]
fn batches_get_the_good_messages_in_front_of_damage_first() {
    let temp = Temp::new();
    let queue = damaged_queue(&temp, 20, &[5]);
    assert_eq!(queue.pop_batch(10).unwrap().len(), 5);
    is_corrupt(queue.pop_batch(10));
    assert_eq!(queue.skip_damaged().unwrap(), 1);
    assert_eq!(queue.pop_batch(10).unwrap().len(), 10);
}

/// Start of the last segment that has a header.
fn newest_segment(path: &Path, segment: usize) -> u64 {
    let content = std::fs::read(path).unwrap();
    let mut starts = (4096..content.len()).step_by(segment);
    starts.rfind(|at| &content[at + 4..at + 8] == b"SEGM").unwrap() as u64
}

#[test]
fn a_lost_first_sector_of_the_newest_segment_costs_only_what_was_in_it() {
    let temp = Temp::new();
    let queue = Options::new().segment_size(SEGMENT).open(temp.path()).unwrap();
    for i in 0..100 {
        queue.push(&numbered(i)).unwrap();
    }
    drop(queue);
    let newest = newest_segment(&temp.path(), SEGMENT as usize);
    overwrite(&temp.path(), newest, &[0x55; 512]);
    for _ in 0..2 {
        let queue = Options::new().open(temp.path()).unwrap();
        assert_eq!(queue.len().unwrap(), 100, "not even counted");
    }
    let (seen, errors) = drain(&Queue::open(temp.path()).unwrap());
    assert!(seen >= 97 && errors > 0, "{seen} messages and {errors} errors");
}

#[test]
fn an_open_queue_whose_newest_segment_is_wiped_out_keeps_its_promises() {
    let temp = Temp::new();
    let queue = Options::new().segment_size(4096).open(temp.path()).unwrap();
    for i in 0..30 {
        queue.push(&numbered(i)).unwrap();
    }
    let newest = newest_segment(&temp.path(), 4096);
    overwrite(&temp.path(), newest, &[0x55; 4096]);
    // This may fail, but what succeeds has to be there afterwards.
    let pushed = (0..5).filter(|i| queue.push(&numbered(100 + i)).is_ok()).count();
    drop(queue);
    let queue = Queue::open(temp.path()).unwrap();
    let mut late = 0;
    while let Ok(Some(message)) = queue.pop() {
        late += usize::from(message.payload() >= &numbered(100)[..]);
    }
    assert_eq!(late, pushed);
}

/// Nothing but `Os` pushes, so nothing says what was on disk when.
#[test]
fn a_queue_that_was_never_synced_opens_with_a_damaged_first_segment() {
    let temp = Temp::new();
    let queue = fast().segment_size(SEGMENT).open(temp.path()).unwrap();
    for i in 0..500 {
        queue.push(&numbered(i)).unwrap();
    }
    drop(queue);
    overwrite(&temp.path(), 4096 + 20, &[0xFF]);
    let (seen, errors) = drain(&fast().open(temp.path()).unwrap());
    assert!(seen > 350 && errors == 1, "{seen} messages and {errors} errors");
}

/// Pops all messages, with their leases ended by exclusive access.
fn count_after_reopening(path: &Path) -> (u32, u32) {
    match Options::new().exclusive(true).open(path) {
        Ok(queue) => drain(&queue),
        Err(_) => (0, 1),
    }
}

/// The disk loses the sector with the start of the first segment, and there is
/// no other segment yet, as in any queue that has seen less than 1 MiB.
#[test]
fn a_lost_first_segment_header_does_not_empty_the_queue_silently() {
    let temp = Temp::new();
    let queue = Queue::open(temp.path()).unwrap();
    for i in 0..100 {
        queue.push(&numbered(i)).unwrap();
    }
    drop(queue);
    overwrite(&temp.path(), 4096, &[0; 512]);
    let (seen, errors) = count_after_reopening(&temp.path());
    assert!(seen == 100 || errors > 0, "{seen} of 100 messages and no error");
}

/// The same with the superblock, which takes a file of at most 8 KiB.
#[test]
fn a_lost_superblock_does_not_empty_the_queue_silently() {
    let temp = Temp::new();
    let queue = Options::new().segment_size(SEGMENT).open(temp.path()).unwrap();
    for i in 0..5 {
        queue.push(&numbered(i)).unwrap();
    }
    drop(queue);
    overwrite(&temp.path(), 0, &[0; 512]);
    let (seen, errors) = count_after_reopening(&temp.path());
    assert!(seen == 5 || errors > 0, "{seen} of 5 messages and no error");
}

/// The frame with a claim is damaged, and other consumers have moved on since.
/// Their frames say that the cursor is past the message, so nothing reads the
/// damaged frame again, and nobody knows that the message was only on loan.
#[test]
fn a_damaged_claim_does_not_lose_the_message_silently() {
    let temp = Temp::new();
    let queue = Queue::open(temp.path()).unwrap();
    queue.push(&numbered(0)).unwrap();
    let claim = 4096 + 144 + (48 + 8 + numbered(0).len() as u64).next_multiple_of(8);
    let _ = queue.claim(LONG).unwrap().unwrap().into_parts();
    for i in 1..4 {
        queue.push(&numbered(i)).unwrap();
    }
    assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(1));
    drop(queue);
    overwrite(&temp.path(), claim + 48, &[0xFF]); // the first byte of its body
    let (seen, errors) = count_after_reopening(&temp.path());
    assert!(seen == 3 || errors > 0, "{seen} of 3 messages and no error");
}

/// The end of the last but one segment is damaged, and so is the first frame of
/// the last one. Its header and the other frames in it are good, and show that
/// there was more.
#[test]
fn damage_on_both_sides_of_the_newest_segments_start_is_not_silent() {
    let temp = Temp::new();
    let queue = Options::new().segment_size(SEGMENT).open(temp.path()).unwrap();
    for i in 0..100 {
        queue.push(&numbered(i)).unwrap();
    }
    drop(queue);
    let newest = newest_segment(&temp.path(), SEGMENT as usize);
    overwrite(&temp.path(), newest - 1024, &[0x55; 1024]);
    overwrite(&temp.path(), newest + 64 + 48, &[0x55; 8]);
    let (seen, errors) = count_after_reopening(&temp.path());
    assert!(errors > 0, "{seen} of 100 messages and no error");
}

/// `shrink` has moved the end of the log to the start of the file and cut off
/// the segment before. Now one bit in the first frame of the newest segment is
/// enough to lose the way there.
#[test]
fn a_damaged_segment_start_after_shrinking_loses_no_messages() {
    let temp = Temp::new();
    let queue = Options::new().segment_size(SEGMENT).open(temp.path()).unwrap();
    queue.push_batch((0..40).map(numbered).collect::<Vec<_>>().iter()).unwrap();
    for i in 40..80 {
        queue.push(&numbered(i)).unwrap();
    }
    let receipts: Vec<_> =
        queue.claim_batch(80, LONG).unwrap().into_iter().map(|d| d.into_parts().1).collect();
    // One message in the middle stays.
    let done: Vec<_> = receipts.iter().filter(|r| **r != receipts[50]).copied().collect();
    assert_eq!(queue.ack_receipts(&done).unwrap(), 79);
    queue.shrink().unwrap();
    for i in 80..85 {
        queue.push(&numbered(i)).unwrap();
    }
    drop(queue);
    let newest = newest_segment_by_number(&temp.path(), SEGMENT as usize);
    overwrite(&temp.path(), newest + 64 + 48, &[0x55]);
    let queue = Options::new().exclusive(true).open(temp.path()).unwrap();
    let mut got = Vec::new();
    while !queue.is_empty().unwrap() {
        match queue.pop() {
            Ok(message) => got.push(message.unwrap().to_vec()),
            Err(_) => drop(queue.skip_damaged().unwrap()),
        }
    }
    let kept = (80..85).filter(|i| got.contains(&numbered(*i))).count();
    assert_eq!(kept, 5, "good messages that were synced");
}

/// Start of the segment with the highest number, wherever it is.
fn newest_segment_by_number(path: &Path, segment: usize) -> u64 {
    let content = std::fs::read(path).unwrap();
    let starts = (4096..content.len()).step_by(segment);
    let segments = starts.filter(|at| &content[at + 4..at + 8] == b"SEGM");
    segments
        .max_by_key(|at| u64::from_le_bytes(content[at + 16..at + 24].try_into().unwrap()))
        .unwrap() as u64
}

/// Length of a frame with `n` numbered messages.
fn push_len(n: u64) -> u64 {
    (48 + n * (8 + numbered(0).len() as u64)).next_multiple_of(8)
}

/// Length of a frame that hands out `n` messages, all of them for the first time.
fn claim_len(n: u64) -> u64 {
    (48 + 5 + 40 * n + 5 + 29u64).next_multiple_of(8)
}

/// Two claims are damaged, and one lies between messages that the other handed
/// out.
#[test]
fn a_damaged_claim_among_messages_of_another_does_not_hide_the_rest() {
    let temp = Temp::new();
    let queue = Queue::open(temp.path()).unwrap();
    queue.push_batch((0..4).map(numbered).collect::<Vec<_>>().iter()).unwrap();
    let _ = queue.claim(LONG).unwrap().unwrap().into_parts();
    queue.push(&numbered(4)).unwrap();
    for job in queue.claim_batch(4, LONG).unwrap() {
        let _ = job.into_parts();
    }
    queue.push(&numbered(5)).unwrap();
    assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(5));
    drop(queue);
    let first = 4096 + 144 + push_len(4);
    let second = first + claim_len(1) + push_len(1);
    for claim in [first, second] {
        overwrite(&temp.path(), claim + 48, &[0xFF]); // the first byte of its body
    }
    let (seen, errors) = count_after_reopening(&temp.path());
    assert!(seen == 5 || errors > 0, "{seen} of 5 messages and no error");
}

/// The damage is to the second segment that has to be read, not to the first.
#[test]
fn a_damaged_claim_after_a_damaged_snapshot_loses_no_messages() {
    let temp = Temp::new();
    let queue = Options::new().segment_size(4096).open(temp.path()).unwrap();
    let mut n = 0;
    while newest_segment(&temp.path(), 4096) == 4096 {
        queue.push(&numbered(n)).unwrap();
        n += 1;
    }
    let newest = newest_segment(&temp.path(), 4096);
    for job in queue.claim_batch(3, LONG).unwrap() {
        let _ = job.into_parts();
    }
    assert_eq!(queue.pop().unwrap().unwrap().payload(), numbered(3));
    // This one says that all of the above is on disk.
    queue.push(&numbered(n)).unwrap();
    drop(queue);
    overwrite(&temp.path(), newest + 64 + 48, &[0xFF]);
    overwrite(&temp.path(), newest + 144 + push_len(1) + 48, &[0xFF]);
    let (seen, _) = count_after_reopening(&temp.path());
    assert_eq!(seen, n, "messages, none of which was damaged");
}
