//! Many threads on one queue, through clones of one handle and through handles
//! of their own.

mod common;

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use common::{FOREVER, Rng, Temp, fast, must_finish, text};
use pmqueue::{Durability, Queue};

const PRODUCERS: u64 = 4;
const CONSUMERS: u64 = 4;

/// Gives each thread its handle.
type Handles = Box<dyn Fn() -> Queue + Send + Sync>;

/// All the ways in which threads can share a queue.
fn ways_to_share(temp: &Temp) -> Vec<(&'static str, Handles)> {
    let options = || fast().segment_size(16 << 10);
    let clones = options().open(temp.file("clones")).unwrap();
    let exclusive = options().exclusive(true).open(temp.file("exclusive")).unwrap();
    let separate = temp.file("separate");
    let mixed = temp.file("mixed");
    let shared = options().open(&mixed).unwrap();
    let turn = AtomicU64::new(0);
    vec![
        ("clones of one handle", Box::new(move || clones.clone())),
        ("clones of an exclusive handle", Box::new(move || exclusive.clone())),
        ("separate handles", Box::new(move || options().open(&separate).unwrap())),
        (
            "both, with different durability",
            Box::new(move || {
                let (full, os) = (Durability::Full, Durability::Os);
                match turn.fetch_add(1, Ordering::Relaxed) % 4 {
                    0 => shared.with_durability(os, os),
                    1 => shared.with_durability(os, full),
                    2 => options().open(&mixed).unwrap(),
                    _ => shared.with_durability(full, os),
                }
            }),
        ),
    ]
}

/// Pushes `0..count`, each marked with the producer, alone or in batches.
fn produce(queue: &Queue, producer: u64, count: u64) {
    let mut rng = Rng::new(producer);
    let mut next = 0;
    while next < count {
        let n = (1 + rng.below(5) as u64).min(count - next);
        let batch: Vec<String> = (next..next + n).map(|i| format!("{producer} {i}")).collect();
        match &batch[..] {
            [one] => drop(queue.push(one).unwrap()),
            many => drop(queue.push_batch(many).unwrap()),
        }
        next += n;
    }
}

fn parse(text: &str) -> (u64, u64) {
    let (producer, i) = text.split_once(' ').unwrap();
    (producer.parse().unwrap(), i.parse().unwrap())
}

#[test]
fn every_message_is_popped_once_and_in_the_order_of_its_producer() {
    const EACH: u64 = 400;
    let temp = Temp::new();
    for (way, handle) in ways_to_share(&temp) {
        let check = handle();
        let received = must_finish(way, move || {
            let handle = &handle;
            let left = &AtomicU64::new(PRODUCERS * EACH);
            thread::scope(|s| {
                for p in 0..PRODUCERS {
                    s.spawn(move || produce(&handle(), p, EACH));
                }
                let consumers: Vec<_> = (0..CONSUMERS)
                    .map(|c| s.spawn(move || pop_until_none_is_left(&handle(), c, left)))
                    .collect();
                consumers.into_iter().map(|c| c.join().unwrap()).collect::<Vec<_>>()
            })
        });

        let mut all = HashSet::new();
        for messages in received {
            // What one consumer gets from one producer is in order.
            let mut last = BTreeMap::new();
            let mut last_id = 0;
            for (id, text) in messages {
                assert!(id > last_id, "{way}: id {id} after {last_id}");
                last_id = id;
                let (producer, i) = parse(&text);
                let before = last.insert(producer, i);
                assert!(before < Some(i), "{way}: {i} of {producer} after {before:?}");
                assert!(all.insert((producer, i)), "{way}: {text} came twice");
            }
        }
        assert_eq!(all.len() as u64, PRODUCERS * EACH, "{way}");
        assert!(check.is_empty().unwrap());
    }
}

/// Pops in various ways until `left` says that everything was received.
fn pop_until_none_is_left(queue: &Queue, consumer: u64, left: &AtomicU64) -> Vec<(u64, String)> {
    let mut rng = Rng::new(100 + consumer);
    let mut got = Vec::new();
    while left.load(Ordering::Relaxed) > 0 {
        let messages = match rng.below(3) {
            0 => queue.pop().unwrap().into_iter().collect(),
            1 => queue.pop_batch(5).unwrap(),
            _ => queue.pop_timeout(Duration::from_millis(5)).unwrap().into_iter().collect(),
        };
        left.fetch_sub(messages.len() as u64, Ordering::Relaxed);
        got.extend(messages.iter().map(|m| (m.id(), text(m))));
    }
    got
}

#[test]
fn everything_is_acknowledged_once_though_consumers_keep_failing() {
    const EACH: u64 = 200;
    let temp = Temp::new();
    for (way, handle) in ways_to_share(&temp) {
        let check = handle();
        let acked = must_finish(way, move || {
            let handle = &handle;
            thread::scope(|s| {
                for p in 0..PRODUCERS {
                    s.spawn(move || produce(&handle(), p, EACH));
                }
                let consumers: Vec<_> = (0..CONSUMERS)
                    .map(|c| s.spawn(move || ack_some(&handle(), c, PRODUCERS * EACH)))
                    .collect();
                consumers.into_iter().flat_map(|c| c.join().unwrap()).collect::<Vec<_>>()
            })
        });
        let unique: HashSet<_> = acked.iter().map(|t| parse(t)).collect();
        assert_eq!(unique.len(), acked.len(), "{way}: something was acknowledged twice");
        assert_eq!(unique.len() as u64, PRODUCERS * EACH, "{way}");
        assert!(check.is_empty().unwrap());
        assert_eq!(check.stats().unwrap().in_flight, 0);
    }
}

/// Claims messages and acknowledges, drops or releases them at random, until
/// all `total` messages have come and gone. Returns those it acknowledged.
fn ack_some(queue: &Queue, consumer: u64, total: u64) -> Vec<String> {
    const LEASE: Duration = Duration::from_secs(600);
    let mut rng = Rng::new(200 + consumer);
    let mut acked = Vec::new();
    // Ids go up to `total`, and an empty queue has seen all that were pushed.
    let done = || queue.is_empty().unwrap() && queue.push_batch([""; 0]).unwrap().start > total;
    while !done() {
        if rng.below(4) == 0 {
            let jobs = queue.claim_batch(6, LEASE).unwrap();
            let (keep, _drop): (Vec<_>, Vec<_>) = jobs.into_iter().partition(|_| rng.below(3) > 0);
            let texts: Vec<String> = keep.iter().map(|j| text(j)).collect();
            assert_eq!(queue.ack_batch(&keep).unwrap(), texts.len());
            acked.extend(texts);
        } else if let Some(job) = queue.claim_timeout(LEASE, Duration::from_millis(5)).unwrap() {
            match rng.below(4) {
                0 => drop(job),
                1 => job.release(Duration::from_millis(rng.below(5) as u64)).unwrap(),
                _ => {
                    acked.push(text(&job));
                    job.ack().unwrap();
                }
            }
        }
    }
    acked
}

#[test]
fn each_waiting_consumer_gets_its_answer() {
    let temp = Temp::new();
    for (way, handle) in ways_to_share(&temp) {
        let (ping, pong) = (handle(), temp.file("pong"));
        let pong = fast().open(pong).unwrap();
        must_finish(way, move || {
            thread::scope(|s| {
                let (ping, pong) = (&ping, &pong);
                s.spawn(move || {
                    for _ in 0..200 {
                        let message = ping.pop_timeout(FOREVER).unwrap().expect("a ping");
                        pong.push(message.payload()).unwrap();
                    }
                });
                for i in 0..200u32 {
                    ping.push(&i.to_le_bytes()).unwrap();
                    let answer = pong.pop_timeout(FOREVER).unwrap().expect("a pong");
                    assert_eq!(answer.payload(), i.to_le_bytes());
                }
            });
        });
    }
}
