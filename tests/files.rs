//! The queue and its file: size limits, reuse of space, sharing, and what is
//! and isn't accepted at open.

mod common;

use std::collections::VecDeque;
use std::path::Path;
use std::time::{Duration, Instant};

use common::{Rng, Temp, drain, fast, file_len, text};
use pmqueue::{Error, Options, Queue};

const LONG: Duration = Duration::from_secs(600);

// ---- space ----

#[test]
fn a_full_queue_takes_messages_again_once_it_is_drained() {
    let temp = Temp::new();
    let max = 8 * 4096;
    let queue = fast().segment_size(4096).max_size(max).open(temp.path()).unwrap();
    let mut first_round = 0;
    for round in 0..5 {
        let mut pushed = 0;
        loop {
            match queue.push(&[round; 500]) {
                Ok(_) => pushed += 1,
                Err(Error::Full) => break,
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(queue.len().unwrap(), pushed, "a refused push leaves nothing");
        assert!(pushed > 20, "round {round} had room for only {pushed}");
        first_round = first_round.max(pushed);
        assert!(pushed + 8 >= first_round, "room was lost: {pushed}, before {first_round}");
        // Drain with claims, which write more than pops do.
        while let Some(job) = queue.claim(LONG).unwrap() {
            assert_eq!(job.payload(), [round; 500]);
            job.ack().unwrap();
        }
    }
}

#[test]
fn space_is_reused_so_the_file_stays_small() {
    let temp = Temp::new();
    let queue = Options::new().segment_size(4096).open(temp.path()).unwrap();
    let mut rng = Rng::new(3);
    let mut waiting = VecDeque::new();
    let mut total = 0;
    for _ in 0..400 {
        let len = rng.below(1000);
        let payload = rng.bytes(len);
        total += payload.len();
        queue.push(&payload).unwrap();
        waiting.push_back(payload);
        if waiting.len() > 20 {
            assert_eq!(queue.pop().unwrap().unwrap().payload(), waiting.pop_front().unwrap());
        }
    }
    let size = file_len(&temp.path());
    assert!(total as u64 > 3 * size, "{size} bytes for {total} of messages");
}

/// Each of these needs three slots in a row.
#[test]
fn space_of_messages_larger_than_a_segment_is_reused() {
    let temp = Temp::new();
    let queue = Options::new().segment_size(4096).open(temp.path()).unwrap();
    for i in 0..100 {
        queue.push(&[i; 10_000]).unwrap();
        assert_eq!(queue.pop().unwrap().unwrap()[0], i);
    }
    let size = file_len(&temp.path());
    assert!(size < 100_000, "{size} bytes after 1 MB of messages");
}

#[test]
fn a_file_may_have_exactly_the_maximum_size() {
    let temp = Temp::new();
    let max = 3 * 4096;
    let queue = Options::new().segment_size(4096).max_size(max).open(temp.path()).unwrap();
    while queue.push(&[0; 200]).is_ok() {}
    assert_eq!(file_len(&temp.path()), max);
}

/// Without syncs there is one every 16 MiB, and freed space waits for it.
#[test]
fn space_is_reused_without_syncs_too() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    let payload = vec![7; 1 << 18];
    for _ in 0..400 {
        queue.push(&payload).unwrap();
        assert!(queue.pop().unwrap().unwrap().payload() == payload);
    }
    let size = file_len(&temp.path());
    assert!(size < 50 << 20, "{size} bytes after 100 MiB of messages");
}

/// The documentation of `Options::max_size` allows acknowledgements to go over
/// it by one segment.
#[test]
fn draining_a_full_queue_goes_over_the_maximum_by_no_more_than_a_segment() {
    for options in [Options::new(), fast()] {
        let temp = Temp::new();
        let max = 16 * 4096;
        let queue = options.segment_size(4096).max_size(max).open(temp.path()).unwrap();
        while queue.push(&[0; 200]).is_ok() {}
        while let Some(job) = queue.claim(LONG).unwrap() {
            job.ack().unwrap();
        }
        let size = file_len(&temp.path());
        assert!(size <= max + 4096, "the file has {size} bytes, the maximum is {max}, {queue:?}");
    }
}

#[test]
fn a_message_that_stays_claimed_does_not_stop_reuse() {
    let temp = Temp::new();
    let max = 16 * 4096;
    let queue = fast().segment_size(4096).max_size(max).open(temp.path()).unwrap();
    queue.push("slow job").unwrap();
    let job = queue.claim(LONG).unwrap().unwrap();
    for _ in 0..1000 {
        queue.push(&[0; 1000]).unwrap();
        queue.pop().unwrap().unwrap();
    }
    drop(job);
    assert_eq!(drain(&queue), ["slow job"]);
}

#[test]
fn shrink_gives_the_space_of_a_backlog_back() {
    let temp = Temp::new();
    let queue = fast().segment_size(4096).open(temp.path()).unwrap();
    let other = fast().open(temp.path()).unwrap();
    queue.push_batch(&vec![[0; 1000]; 500]).unwrap();
    for _ in 0..200 {
        queue.push(&[0; 1000]).unwrap();
    }
    assert_eq!(queue.pop_batch(700).unwrap().len(), 700);
    let before = queue.stats().unwrap();
    assert!(before.file_size > 700_000 && before.reusable > 600_000, "{before:?}");
    queue.shrink().unwrap();
    assert!(file_len(&temp.path()) <= 4 * 4096, "{:?}", queue.stats().unwrap());

    // The handle that didn't shrink it goes on as if nothing had happened.
    other.push("other").unwrap();
    for i in 0..100 {
        other.push(&[i; 1000]).unwrap();
    }
    assert_eq!(text(&queue.pop().unwrap().unwrap()), "other");
    for i in 0..100 {
        assert_eq!(queue.pop().unwrap().unwrap().payload(), [i; 1000]);
    }
    assert_eq!(fast().open(temp.path()).unwrap().verify().unwrap(), 0);
}

/// A message at the end of the file keeps the file long. Once it is gone the
/// file has to become short, whichever segment it was in.
/// Only the number is wrong, nothing comes of it.
#[test]
#[ignore = "known bug: free space is counted that the file doesn't have any more"]
fn other_handles_notice_that_the_file_has_become_shorter() {
    let temp = Temp::new();
    let a = fast().segment_size(4096).open(temp.path()).unwrap();
    let b = fast().open(temp.path()).unwrap();
    for _ in 0..100 {
        a.push(&[1; 1000]).unwrap();
    }
    a.pop_batch(100).unwrap();
    a.sync().unwrap();
    // The last segment is at the start of the file now.
    for _ in 0..5 {
        a.push(&[1; 1000]).unwrap();
    }
    a.pop_batch(4).unwrap();
    b.stats().unwrap();
    a.shrink().unwrap();
    let stats = b.stats().unwrap();
    assert!(stats.reusable <= stats.file_size, "{stats:?}");
}

#[test]
fn shrink_works_right_after_the_last_message_was_popped() {
    let temp = Temp::new();
    let queue = fast().segment_size(4096).open(temp.path()).unwrap();
    for _ in 0..100 {
        queue.push(&[0; 1000]).unwrap();
    }
    queue.push("last").unwrap();
    queue.pop_batch(100).unwrap();
    queue.shrink().unwrap();
    assert_eq!(drain(&queue), ["last"], "shrinking loses nothing");
    queue.shrink().unwrap();
    assert!(file_len(&temp.path()) <= 4 * 4096, "{:?}", queue.stats().unwrap());
}

/// The first message leaves too little room in its segment for the frame that
/// pops it, so that one starts the second segment, and there is no third.
#[test]
fn an_empty_queue_is_not_full() {
    let temp = Temp::new();
    let queue = Options::new().segment_size(4096).max_size(3 * 4096).open(temp.path()).unwrap();
    for round in 0..5 {
        let result = queue.push(&[0; 3800]);
        assert!(result.is_ok(), "{result:?} in round {round}, {:?}", queue.stats().unwrap());
        queue.pop().unwrap().unwrap();
    }
}

#[test]
fn messages_can_be_larger_than_a_segment() {
    let temp = Temp::new();
    let queue = fast().segment_size(4096).open(temp.path()).unwrap();
    let mut rng = Rng::new(4);
    let sizes = [4000, 4096, 100_000, 10, 1 << 20, 0, 5000];
    let sent = sizes.map(|n| rng.bytes(n));
    for _ in 0..3 {
        for payload in &sent {
            queue.push(payload).unwrap();
        }
        let first = queue.claim(LONG).unwrap().unwrap();
        assert!(first.payload() == sent[0]);
        drop(first);
        let reopened = fast().open(temp.path()).unwrap();
        for payload in &sent {
            assert!(reopened.pop().unwrap().unwrap().payload() == payload);
        }
    }
    assert!(file_len(&temp.path()) < 5 << 20, "space of large messages is reused");
}

// ---- sharing ----

#[test]
fn handles_opened_separately_see_the_same_queue() {
    let temp = Temp::new();
    let a = fast().segment_size(4096).open(temp.path()).unwrap();
    let b = fast().open(temp.path()).unwrap();
    for i in 0..200 {
        a.push(&format!("a{i}")).unwrap();
        b.push(&format!("b{i}")).unwrap();
        assert_eq!(text(&b.pop().unwrap().unwrap()), format!("a{i}"));
        let job = a.claim(LONG).unwrap().unwrap();
        assert_eq!(text(&job), format!("b{i}"));
        assert_eq!(b.stats().unwrap().in_flight, 1);
        let (_, receipt) = job.into_parts();
        assert_eq!(b.ack_receipts(&[receipt]).unwrap(), 1);
    }
    assert!(a.is_empty().unwrap());
}

#[test]
fn an_exclusive_queue_keeps_others_out_until_it_is_closed() {
    let temp = Temp::new();
    let impatient = Options::new().busy_timeout(Duration::ZERO);
    let queue = Options::new().exclusive(true).open(temp.path()).unwrap();
    queue.push("a").unwrap();
    assert!(matches!(impatient.open(temp.path()), Err(Error::Busy)));
    assert!(matches!(impatient.clone().exclusive(true).open(temp.path()), Err(Error::Busy)));
    let clone = queue.clone();
    drop(queue);
    assert!(matches!(impatient.open(temp.path()), Err(Error::Busy)), "a clone holds it too");
    drop(clone);
    assert_eq!(drain(&fast().open(temp.path()).unwrap()), ["a"]);
}

#[test]
fn an_open_shared_queue_is_busy_while_somebody_has_it_exclusively() {
    let temp = Temp::new();
    let shared = Options::new().busy_timeout(Duration::from_millis(50)).open(temp.path()).unwrap();
    shared.push("a").unwrap();
    let exclusive = fast().exclusive(true).open(temp.path()).unwrap();
    let start = Instant::now();
    assert!(matches!(shared.push("b"), Err(Error::Busy)));
    assert!(start.elapsed() >= Duration::from_millis(50), "gave up too early");
    assert!(matches!(shared.pop(), Err(Error::Busy)));
    assert!(matches!(shared.len(), Err(Error::Busy)));
    exclusive.push("c").unwrap();
    drop(exclusive);
    assert_eq!(drain(&shared), ["a", "c"]);
}

#[test]
fn a_busy_queue_is_waited_for() {
    let temp = Temp::new();
    let exclusive = fast().exclusive(true).open(temp.path()).unwrap();
    let path = temp.path();
    let waiter = std::thread::spawn(move || fast().open(path).unwrap().pop().unwrap());
    exclusive.push("a").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    drop(exclusive);
    assert_eq!(text(&waiter.join().unwrap().unwrap()), "a");
}

#[test]
fn opening_exclusively_ends_the_leases_of_consumers_that_are_gone() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    queue.push_batch(["a", "b", "c"]).unwrap();
    for job in queue.claim_batch(2, LONG).unwrap() {
        let _ = job.into_parts();
    }
    drop(queue);
    let queue = fast().exclusive(true).open(temp.path()).unwrap();
    let jobs = queue.claim_batch(9, LONG).unwrap();
    let got: Vec<_> = jobs.iter().map(|j| (text(j), j.attempts())).collect();
    assert_eq!(got, [("a".into(), 2), ("b".into(), 2), ("c".into(), 1)]);
}

#[test]
fn many_threads_can_create_the_same_queue_at_once() {
    for _ in 0..10 {
        let temp = Temp::new();
        let path = temp.path();
        std::thread::scope(|s| {
            for i in 0..8 {
                let path = &path;
                s.spawn(move || fast().open(path).unwrap().push(&format!("{i}")).unwrap());
            }
        });
        let mut got = drain(&fast().open(path).unwrap());
        got.sort();
        assert_eq!(got, ["0", "1", "2", "3", "4", "5", "6", "7"]);
    }
}

// ---- opening ----

#[test]
fn the_segment_size_must_be_a_multiple_of_4096_up_to_1_gib() {
    let temp = Temp::new();
    for bad in [0, 1, 4095, 4097, 6000, (1 << 30) + 4096, u32::MAX] {
        let result = Options::new().segment_size(bad).open(temp.path());
        assert!(matches!(result, Err(Error::InvalidOption("segment_size"))), "{bad}");
    }
    for good in [4096, 12288, 1 << 30] {
        let queue = fast().segment_size(good).open(temp.file(&good.to_string())).unwrap();
        queue.push("a").unwrap();
        assert_eq!(drain(&queue), ["a"]);
    }
}

#[test]
fn a_file_keeps_the_segment_size_it_was_created_with() {
    let temp = Temp::new();
    fast().segment_size(8192).open(temp.path()).unwrap().push("a").unwrap();
    let queue = fast().segment_size(1 << 20).open(temp.path()).unwrap();
    for _ in 0..20 {
        queue.push(&[0; 4000]).unwrap();
    }
    assert!(file_len(&temp.path()) < 1 << 20);
}

#[test]
fn a_path_that_cannot_be_opened_is_an_io_error() {
    let temp = Temp::new();
    assert!(matches!(Queue::open(temp.file("no/such/dir")), Err(Error::Io(_))));
    assert!(matches!(Queue::open(temp.path().parent().unwrap()), Err(Error::Io(_))));
    assert!(matches!(Queue::open("\0"), Err(Error::Io(_))));
}

/// Opens a file with this content, which must fail and leave the file alone.
fn refused(path: &Path, content: &[u8]) -> Error {
    std::fs::write(path, content).unwrap();
    let error = Queue::open(path).expect_err("this file must be refused");
    assert!(std::fs::read(path).unwrap() == content, "the file was changed");
    error
}

#[test]
fn a_file_that_is_not_a_queue_is_refused_and_left_alone() {
    let temp = Temp::new();
    let path = temp.path();
    let mut rng = Rng::new(5);
    let mut contents: Vec<Vec<u8>> = vec![
        b"x".to_vec(),
        b"Dear diary".to_vec(),
        "# A text file\n".repeat(1000).into_bytes(),
        b"SQLite format 3\0".repeat(600),
        vec![0; 100_000],
    ];
    contents.extend((0..20).map(|i| rng.bytes(1 + i * 777)));
    for content in contents {
        let error = refused(&path, &content);
        assert!(matches!(error, Error::NotAQueue), "{error:?} for {} bytes", content.len());
    }
}

/// `Queue::open` takes a file for one whose creation was cut short if it starts
/// with 64 zeros and is no longer than two pages. Creation never leaves
/// anything but zeros in the rest of the first page, though.
#[test]
fn a_short_file_that_starts_with_zeros_and_holds_data_is_left_alone() {
    let temp = Temp::new();
    let mut content = vec![0; 128];
    content.extend_from_slice(b"somebody's data");
    let error = refused(&temp.path(), &content);
    assert!(matches!(error, Error::NotAQueue), "{error:?}");
}

#[test]
fn an_empty_file_becomes_a_queue() {
    let temp = Temp::new();
    std::fs::write(temp.path(), b"").unwrap();
    let queue = Queue::open(temp.path()).unwrap();
    queue.push("a").unwrap();
    assert_eq!(drain(&queue), ["a"]);
}

/// The bytes of a small queue file.
fn sample(temp: &Temp) -> Vec<u8> {
    fast().segment_size(4096).open(temp.path()).unwrap().push("a").unwrap();
    std::fs::read(temp.path()).unwrap()
}

#[test]
fn a_file_of_a_future_version_is_refused_and_left_alone() {
    let temp = Temp::new();
    let mut content = sample(&temp);
    content[8..12].copy_from_slice(&2u32.to_le_bytes());
    let error = refused(&temp.path(), &content);
    assert!(matches!(error, Error::UnsupportedVersion(2)), "{error:?}");
}

#[test]
fn a_damaged_file_header_is_refused_and_left_alone() {
    let temp = Temp::new();
    let good = sample(&temp);
    // What the Java test did.
    let mut content = good.clone();
    content[..8].fill(0xFF);
    assert!(matches!(refused(&temp.path(), &content), Error::NotAQueue));
    for at in 12..64 {
        let mut content = good.clone();
        content[at] ^= 1;
        let error = refused(&temp.path(), &content);
        assert!(matches!(error, Error::Corrupt { what: "superblock", .. }), "{at}: {error:?}");
    }
}

#[test]
fn errors_say_what_is_wrong() {
    let temp = Temp::new();
    let error = refused(&temp.path(), b"not a queue");
    assert_eq!(error.to_string(), "not a pmqueue file");
    let error = Queue::open(temp.file("no/such/dir")).unwrap_err();
    assert!(std::error::Error::source(&error).is_some());
}
