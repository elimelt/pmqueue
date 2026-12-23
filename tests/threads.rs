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

/// Something that a thread did, and when it began and ended.
struct Call {
    pushed: bool,
    /// Of the messages pushed or popped. None, if the queue was empty.
    ids: std::ops::Range<u64>,
    began: u64,
    ended: u64,
}

/// Whether what the threads saw can be explained by calls that took effect one
/// after the other, each at some moment between its beginning and its end
/// (linearizability). For a queue whose ids give the order, that is so if none of
/// the following four things has happened.
fn check_order(mut calls: Vec<Call>, total: u64) {
    calls.sort_by_key(|c| c.ids.start);
    let mut times = [vec![(0, 0); total as usize + 1], vec![(0, 0); total as usize + 1]];
    for pushed in [true, false] {
        // 1. Messages are missing, come twice, or others came into a batch.
        // 2. A call that had ended before another one began is behind it.
        let mut next = 1;
        for c in calls.iter().filter(|c| c.pushed == pushed && !c.ids.is_empty()) {
            assert_eq!(c.ids.start, next, "ids of calls, pushed = {pushed}");
            next = c.ids.end;
            for id in c.ids.clone() {
                times[usize::from(pushed)][id as usize] = (c.began, c.ended);
            }
        }
        assert_eq!(next, total + 1);
        let mut first_end = u64::MAX;
        for (id, &(began, ended)) in times[usize::from(pushed)].iter().enumerate().skip(1).rev() {
            assert!(began < first_end, "message {id} is out of order, pushed = {pushed}");
            first_end = first_end.min(ended);
        }
    }
    let [pops, pushes] = times;
    // 3. A message came out before it went in.
    for (id, (pop, push)) in pops.iter().zip(&pushes).enumerate().skip(1) {
        assert!(push.0 < pop.1, "message {id} was popped before it was pushed");
    }
    // 4. A queue that had messages in it all the time was called empty.
    let mut there: Vec<(u64, u64)> =
        pushes.iter().zip(&pops).skip(1).map(|(a, b)| (a.1, b.0)).collect();
    there.retain(|(from, to)| from < to);
    there.sort_unstable();
    let mut spans: Vec<(u64, u64)> = Vec::new();
    for (from, to) in there {
        match spans.last_mut() {
            // Moments are whole numbers, and no two events share one.
            Some(last) if from <= last.1 + 1 => last.1 = last.1.max(to),
            _ => spans.push((from, to)),
        }
    }
    for c in calls.iter().filter(|c| c.ids.is_empty()) {
        let n = spans.partition_point(|span| span.0 <= c.began);
        let full = n > 0 && spans[n - 1].1 >= c.ended;
        assert!(!full, "the queue was not empty from {} to {}", c.began, c.ended);
    }
}

#[test]
fn calls_take_effect_one_after_the_other() {
    const EACH: u64 = 1000;
    let temp = Temp::new();
    for (way, handle) in ways_to_share(&temp) {
        let calls = must_finish(way, move || {
            let handle = &handle;
            let clock = &AtomicU64::new(0);
            let left = &AtomicU64::new(PRODUCERS * EACH);
            let now = move || clock.fetch_add(1, Ordering::SeqCst);
            thread::scope(|s| {
                let producers = (0..PRODUCERS).map(|p| {
                    s.spawn(move || {
                        let (queue, mut rng) = (handle(), Rng::new(p));
                        let (mut calls, mut todo) = (Vec::new(), EACH);
                        while todo > 0 {
                            let n = (1 + rng.below(3) as u64).min(todo);
                            todo -= n;
                            let began = now();
                            let ids = if n == 1 {
                                let id = queue.push("x").unwrap();
                                id..id + 1
                            } else {
                                queue.push_batch((0..n).map(|_| "x")).unwrap()
                            };
                            calls.push(Call { pushed: true, ids, began, ended: now() });
                            // So that consumers find the queue empty now and then.
                            if rng.below(20) == 0 {
                                thread::sleep(Duration::from_micros(200));
                            }
                        }
                        calls
                    })
                });
                let producers: Vec<_> = producers.collect();
                let consumers = (0..CONSUMERS).map(|c| {
                    s.spawn(move || {
                        let (queue, mut rng) = (handle(), Rng::new(100 + c));
                        let mut calls = Vec::new();
                        while left.load(Ordering::Relaxed) > 0 {
                            let began = now();
                            let got = queue.pop_batch(1 + rng.below(3)).unwrap();
                            let ended = now();
                            left.fetch_sub(got.len() as u64, Ordering::Relaxed);
                            let first = got.first().map_or(0, |m| m.id());
                            let ids = first..first + got.len() as u64;
                            assert!(got.iter().map(|m| m.id()).eq(ids.clone()));
                            calls.push(Call { pushed: false, ids, began, ended });
                        }
                        calls
                    })
                });
                let consumers: Vec<_> = consumers.collect();
                let all = producers.into_iter().chain(consumers);
                all.flat_map(|t| t.join().unwrap()).collect::<Vec<_>>()
            })
        });
        assert!(calls.iter().any(|c| c.ids.is_empty()), "the queue was never empty");
        check_order(calls, PRODUCERS * EACH);
    }
}

#[test]
fn the_check_of_the_order_finds_every_kind_of_mistake() {
    let call = |pushed, ids, began, ended| Call { pushed, ids, began, ended };
    let bad: [Vec<Call>; 6] = [
        // Popped twice, and not at all.
        vec![call(true, 1..2, 0, 1), call(false, 1..2, 2, 3), call(false, 1..2, 4, 5)],
        vec![call(true, 1..2, 0, 1)],
        // The second push came first, and then the second pop.
        vec![call(true, 2..3, 0, 1), call(true, 1..2, 2, 3), call(false, 1..3, 4, 5)],
        vec![call(true, 1..3, 0, 1), call(false, 2..3, 2, 3), call(false, 1..2, 4, 5)],
        vec![call(false, 1..2, 0, 1), call(true, 1..2, 2, 3)],
        // One message or the other was there while the queue was called empty.
        vec![
            call(true, 1..2, 0, 1),
            call(false, 0..0, 2, 9),
            call(true, 2..3, 3, 4),
            call(false, 1..2, 5, 6),
            call(false, 2..3, 10, 11),
        ],
    ];
    let totals = [1, 1, 2, 2, 1, 2];
    for (n, (calls, total)) in bad.into_iter().zip(totals).enumerate() {
        assert!(std::panic::catch_unwind(|| check_order(calls, total)).is_err(), "mistake {n}");
    }
    check_order(
        vec![
            call(true, 1..2, 0, 1),
            call(false, 0..0, 2, 9),
            call(false, 1..2, 3, 6),
            call(true, 2..3, 4, 7),
            call(false, 2..3, 10, 11),
        ],
        2,
    );
}
