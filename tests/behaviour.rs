//! What a queue does for one user: pushing, popping, reopening. Covers what the
//! tests of the Java version covered, and the basics of the new interface.

mod common;

use std::time::{Duration, SystemTime};

use common::{Rng, Temp, drain, fast, text};
use pmqueue::{Durability, Error, NewMessage, Options, Queue};

// ---- ported from PersistentMessageQueueTest and friends ----

#[test]
fn a_new_queue_is_empty() {
    let temp = Temp::new();
    let queue = Queue::open(temp.path()).unwrap();
    assert!(temp.path().exists());
    assert!(queue.is_empty().unwrap());
    assert_eq!(queue.len().unwrap(), 0);
    assert!(queue.pop().unwrap().is_none());
    assert!(queue.claim(Duration::from_secs(1)).unwrap().is_none());
}

#[test]
fn a_pushed_message_comes_back_once() {
    let temp = Temp::new();
    let queue = Queue::open(temp.path()).unwrap();
    queue.push(NewMessage::new(b"test").kind(1)).unwrap();
    assert!(!queue.is_empty().unwrap());

    let message = queue.pop().unwrap().unwrap();
    assert_eq!(message.payload(), b"test");
    assert_eq!(message.kind(), 1);
    assert!(queue.is_empty().unwrap());
    assert!(queue.pop().unwrap().is_none());
}

#[test]
fn messages_of_every_size_come_back_in_order_and_unchanged() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    let mut rng = Rng::new(1);
    let mut sizes = vec![0, 1, 100, 1024, 1 << 20, 0];
    sizes.extend((0..100).map(|_| rng.below(1024)));
    let sent: Vec<Vec<u8>> = sizes.into_iter().map(|n| rng.bytes(n)).collect();
    for (kind, payload) in sent.iter().enumerate() {
        queue.push(NewMessage::new(payload).kind(kind as u32)).unwrap();
    }
    for (kind, payload) in sent.iter().enumerate() {
        let message = queue.pop().unwrap().unwrap();
        assert!(message.payload() == payload, "message {kind} changed");
        assert_eq!(message.kind(), kind as u32);
    }
    assert!(queue.is_empty().unwrap());
}

#[test]
fn binary_messages_survive_a_reopen() {
    let temp = Temp::new();
    let mut rng = Rng::new(2);
    let sent: Vec<(u32, Vec<u8>)> = (0..100)
        .map(|_| {
            let len = rng.below(100);
            let mut payload = rng.bytes(len);
            payload.iter_mut().filter(|b| **b < 25).for_each(|b| *b = 0);
            (rng.next() as u32, payload)
        })
        .collect();

    let queue = fast().open(temp.path()).unwrap();
    for (kind, payload) in &sent {
        queue.push(NewMessage::new(payload).kind(*kind)).unwrap();
    }
    drop(queue);

    let queue = fast().open(temp.path()).unwrap();
    let got: Vec<_> =
        queue.pop_batch(1000).unwrap().iter().map(|m| (m.kind(), m.to_vec())).collect();
    assert_eq!(got, sent);
}

#[test]
fn a_queue_that_is_opened_and_closed_all_the_time_keeps_everything() {
    let temp = Temp::new();
    for i in 0..10 {
        Queue::open(temp.path()).unwrap().push(&format!("cycle{i}")).unwrap();
    }
    let queue = Queue::open(temp.path()).unwrap();
    let want: Vec<String> = (0..10).map(|i| format!("cycle{i}")).collect();
    assert_eq!(drain(&queue), want);
}

#[test]
fn popped_messages_stay_gone_after_a_reopen() {
    let temp = Temp::new();
    for i in 0..10 {
        let queue = Queue::open(temp.path()).unwrap();
        queue.push_batch([&format!("a{i}"), &format!("b{i}")]).unwrap();
        // One behind the pushes, so the queue grows by one each time.
        let front = if i % 2 == 0 { format!("a{}", i / 2) } else { format!("b{}", i / 2) };
        assert_eq!(text(&queue.pop().unwrap().unwrap()), front);
    }
    assert_eq!(Queue::open(temp.path()).unwrap().len().unwrap(), 10);
}

#[test]
fn filling_and_draining_over_and_over_works() {
    let temp = Temp::new();
    let queue = fast().segment_size(4096).open(temp.path()).unwrap();
    for _ in 0..10 {
        let sent: Vec<String> = (0..100).map(|i| format!("stress{i}")).collect();
        for payload in &sent {
            queue.push(payload).unwrap();
        }
        for payload in &sent {
            assert_eq!(&text(&queue.pop().unwrap().unwrap()), payload);
        }
        assert!(queue.is_empty().unwrap());
    }
}

#[test]
fn queues_with_different_settings_do_not_affect_each_other() {
    let temp = Temp::new();
    let a = fast().segment_size(4096).max_size(8192).open(temp.file("a")).unwrap();
    let b = Options::new().exclusive(true).open(temp.file("b")).unwrap();
    for i in 0..5 {
        a.push(&format!("a{i}")).unwrap();
        b.push(&format!("b{i}")).unwrap();
    }
    assert!(matches!(a.push(&[0; 5000]), Err(Error::Full)));
    b.push(&[0; 5000]).unwrap();
    for i in 0..5 {
        assert_eq!(text(&a.pop().unwrap().unwrap()), format!("a{i}"));
        assert_eq!(text(&b.pop().unwrap().unwrap()), format!("b{i}"));
    }
    assert!(a.is_empty().unwrap());
    assert_eq!(b.len().unwrap(), 1);
}

/// What `DefaultMessageConsumer` did: try a message up to three times with a
/// pause in between, then give up on it and go on with the next.
#[test]
fn a_consumer_can_retry_a_message_with_a_delay_and_then_give_up() {
    const MAX_ATTEMPTS: u32 = 3;
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    queue.push_batch(["good", "fails twice", "always fails"]).unwrap();

    let mut handled = Vec::new();
    let mut gave_up = Vec::new();
    while !queue.is_empty().unwrap() {
        let lease = Duration::from_secs(600);
        let job = queue.claim_timeout(lease, common::FOREVER).unwrap().unwrap();
        let ok = match text(&job).as_str() {
            "good" => true,
            "fails twice" => job.attempts() == 3,
            _ => false,
        };
        if ok {
            handled.push((text(&job), job.attempts()));
            job.ack().unwrap();
        } else if job.attempts() >= MAX_ATTEMPTS {
            gave_up.push((text(&job), job.attempts()));
            job.ack().unwrap();
        } else {
            job.release(Duration::from_millis(20)).unwrap();
        }
    }
    assert_eq!(handled, [("good".into(), 1), ("fails twice".into(), 3)]);
    assert_eq!(gave_up, [("always fails".into(), 3)]);
}

/// What `DefaultMessageProducer` did: data and a type, any `int` allowed.
#[test]
fn a_producer_can_use_any_kind() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    let kinds = [i32::MIN, -1, 0, 1, i32::MAX];
    for kind in kinds {
        queue.push(NewMessage::new(b"test").kind(kind as u32)).unwrap();
    }
    for kind in kinds {
        assert_eq!(queue.pop().unwrap().unwrap().kind() as i32, kind);
    }
}

// ---- new ----

#[test]
fn ids_count_up_from_one_and_are_never_reused() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    assert_eq!(queue.push("a").unwrap(), 1);
    assert_eq!(queue.push_batch(["b", "c", "d"]).unwrap(), 2..5);
    assert_eq!(queue.pop().unwrap().unwrap().id(), 1);
    let ids: Vec<u64> = queue.pop_batch(9).unwrap().iter().map(|m| m.id()).collect();
    assert_eq!(ids, [2, 3, 4]);
    drop(queue);
    let queue = fast().open(temp.path()).unwrap();
    assert_eq!(queue.push("e").unwrap(), 5);
}

#[test]
fn anything_that_looks_like_bytes_can_be_pushed() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    queue.push("str").unwrap();
    queue.push(&String::from("string")).unwrap();
    queue.push(b"array").unwrap();
    queue.push(&vec![1, 2, 3]).unwrap();
    queue.push(&[4u8, 5][..]).unwrap();
    let got: Vec<Vec<u8>> = queue.pop_batch(9).unwrap().iter().map(|m| m.to_vec()).collect();
    assert_eq!(got, [&b"str"[..], b"string", b"array", &[1, 2, 3], &[4, 5]]);
}

#[test]
fn a_message_can_be_used_as_bytes_and_printed() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    queue.push(NewMessage::new(b"some bytes").kind(3)).unwrap();
    let message = queue.pop().unwrap().unwrap();
    let bytes: &[u8] = message.as_ref();
    assert_eq!(bytes, b"some bytes");
    assert_eq!(&message[..4], b"some");
    // Without the payload, which may be large or secret.
    let shown = format!("{message:?}");
    assert!(shown.contains("id: 1, kind: 3, attempts: 1, payload_len: 10"), "{shown}");
}

#[test]
fn a_message_knows_when_it_was_pushed() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    // Whole milliseconds, so it can seem a little early.
    let before = SystemTime::now() - Duration::from_millis(1);
    queue.push("one").unwrap();
    queue.push_batch(["two", "three"]).unwrap();
    let after = SystemTime::now();
    drop(queue);
    for message in fast().open(temp.path()).unwrap().pop_batch(9).unwrap() {
        assert!(before <= message.pushed_at() && message.pushed_at() <= after);
    }
}

#[test]
fn a_batch_keeps_kinds_and_order() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    let batch: Vec<NewMessage> =
        [&b"a"[..], b"", b"c"].iter().zip(7..).map(|(p, k)| NewMessage::new(p).kind(k)).collect();
    queue.push_batch(batch).unwrap();
    let got: Vec<_> = queue.pop_batch(9).unwrap().iter().map(|m| (m.kind(), m.to_vec())).collect();
    assert_eq!(got, [(7, b"a".to_vec()), (8, vec![]), (9, b"c".to_vec())]);
}

#[test]
fn a_batch_that_does_not_fit_leaves_nothing_behind() {
    let temp = Temp::new();
    let queue = fast().segment_size(4096).max_size(4096 * 4).open(temp.path()).unwrap();
    queue.push("before").unwrap();
    let batch = vec![vec![1; 1000]; 100];
    assert!(matches!(queue.push_batch(&batch), Err(Error::Full)));
    assert_eq!(queue.len().unwrap(), 1);
    assert_eq!(queue.push("after").unwrap(), 2, "the failed batch used no ids");
    assert_eq!(drain(&queue), ["before", "after"]);
}

#[test]
fn an_empty_batch_changes_nothing() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    queue.push("a").unwrap();
    let before = std::fs::read(temp.path()).unwrap();
    assert_eq!(queue.push_batch(Vec::<&str>::new()).unwrap(), 2..2);
    assert!(std::fs::read(temp.path()).unwrap() == before);
    assert_eq!(queue.push("b").unwrap(), 2);
}

#[test]
fn pop_batch_takes_what_is_there_up_to_the_maximum() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    queue.push("0").unwrap();
    queue.push_batch(["1", "2", "3"]).unwrap();
    queue.push("4").unwrap();
    let sizes = [0, 2, 1, 10, 10].map(|max| queue.pop_batch(max).unwrap().len());
    assert_eq!(sizes, [0, 2, 1, 2, 0]);
}

#[test]
fn len_and_stats_count_waiting_and_claimed_messages() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    queue.push_batch(["a", "b", "c", "d"]).unwrap();
    queue.pop().unwrap();
    let claimed = queue.claim(Duration::from_secs(600)).unwrap().unwrap();
    let stats = queue.stats().unwrap();
    assert_eq!((stats.ready, stats.in_flight), (2, 1));
    assert_eq!(stats.file_size, common::file_len(&temp.path()));
    assert_eq!(queue.len().unwrap(), 3);
    claimed.ack().unwrap();
    assert_eq!(queue.len().unwrap(), 2);
    assert_eq!(queue.verify().unwrap(), 2);
}

#[test]
fn a_message_outlives_the_queue_and_its_file() {
    let temp = Temp::new();
    let queue = fast().segment_size(4096).open(temp.path()).unwrap();
    queue.push("keep me").unwrap();
    let message = queue.pop().unwrap().unwrap();
    for _ in 0..100 {
        queue.push(&[0xFF; 1000]).unwrap();
        queue.pop().unwrap();
    }
    drop(queue);
    drop(temp);
    assert_eq!(message.payload(), b"keep me");
}

#[test]
fn handles_with_other_durability_levels_share_the_queue() {
    let temp = Temp::new();
    let queue = Queue::open(temp.path()).unwrap();
    let levels = [Durability::Full, Durability::Os];
    let mut n = 0;
    for push in levels {
        for ack in levels {
            let other = queue.with_durability(push, ack);
            queue.push(&format!("{n}")).unwrap();
            other.push(&format!("{}", n + 1)).unwrap();
            assert_eq!(text(&other.pop().unwrap().unwrap()), format!("{n}"));
            other.claim(Duration::from_secs(600)).unwrap().unwrap().ack().unwrap();
            n += 2;
        }
    }
    assert!(queue.is_empty().unwrap());
}

/// That it reaches the disk is for the crash simulator to show.
#[test]
fn sync_covers_an_empty_queue_and_unsynced_work() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    queue.sync().unwrap();
    queue.push_batch(["a", "b"]).unwrap();
    queue.pop().unwrap();
    queue.sync().unwrap();
    queue.sync().unwrap();
    drop(queue);
    assert_eq!(drain(&fast().open(temp.path()).unwrap()), ["b"]);
}
