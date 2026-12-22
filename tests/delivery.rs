//! Claiming messages: leases, acknowledgements, second deliveries, waiting.

mod common;

use std::thread;
use std::time::{Duration, Instant};

use common::{FOREVER, Temp, drain, fast, must_finish, text};
use pmqueue::{Error, Queue};

const LONG: Duration = Duration::from_secs(600);
const SHORT: Duration = Duration::from_millis(30);

/// A queue holding these messages.
fn queue_of(temp: &Temp, messages: &[&str]) -> Queue {
    let queue = fast().open(temp.path()).unwrap();
    queue.push_batch(messages).unwrap();
    queue
}

#[test]
fn a_claimed_message_is_hidden_until_it_is_acknowledged() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["a", "b"]);
    let a = queue.claim(LONG).unwrap().unwrap();
    assert_eq!((text(&a), a.attempts()), ("a".into(), 1));
    assert_eq!(drain(&queue), ["b"]);
    assert_eq!(queue.len().unwrap(), 1, "still there while it is claimed");
    a.ack().unwrap();
    assert!(queue.is_empty().unwrap());
}

#[test]
fn a_dropped_delivery_goes_back_to_the_front() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["a", "b"]);
    drop(queue.claim(LONG).unwrap());
    let a = queue.claim(LONG).unwrap().unwrap();
    assert_eq!((text(&a), a.attempts()), ("a".into(), 2));
}

#[test]
fn a_consumer_that_panics_gives_its_message_back() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["a"]);
    let worker = queue.clone();
    let result = thread::spawn(move || {
        let _job = worker.claim(LONG).unwrap().unwrap();
        std::panic::resume_unwind(Box::new("consumer failed"));
    })
    .join();
    assert!(result.is_err());
    assert_eq!(drain(&queue), ["a"]);
}

#[test]
fn a_released_message_comes_back_after_its_delay() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["later", "now", "never"]);
    let [later, now, never] = queue.claim_batch(3, LONG).unwrap().try_into().unwrap();
    now.release(Duration::ZERO).unwrap();
    let start = Instant::now();
    later.release(Duration::from_millis(100)).unwrap();
    never.release(LONG).unwrap();

    assert_eq!(text(&queue.pop_timeout(FOREVER).unwrap().unwrap()), "now");
    assert_eq!(text(&queue.pop_timeout(FOREVER).unwrap().unwrap()), "later");
    // The two clocks are not the same one, so allow a little.
    assert!(start.elapsed() >= Duration::from_millis(90));
    assert!(queue.pop().unwrap().is_none());
    assert_eq!(queue.len().unwrap(), 1);
}

#[test]
fn a_message_whose_lease_ran_out_is_delivered_ahead_of_newer_ones() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["a", "b", "c"]);
    let late = queue.claim(SHORT).unwrap().unwrap();
    thread::sleep(2 * SHORT);
    queue.push("d").unwrap();
    let again = queue.claim(LONG).unwrap().unwrap();
    assert_eq!((text(&again), again.attempts()), ("a".into(), 2));
    assert_eq!(again.id(), late.id());
    assert_eq!(drain(&queue), ["b", "c", "d"]);
}

#[test]
fn whoever_lost_the_lease_can_do_nothing_with_the_message_any_more() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["a"]);
    let [first, second, third] = [(); 3].map(|()| {
        let claimed = queue.claim_timeout(SHORT, FOREVER).unwrap().unwrap();
        thread::sleep(2 * SHORT);
        claimed
    });
    let winner = queue.claim(LONG).unwrap().unwrap();
    assert_eq!(winner.attempts(), 4);

    assert!(matches!(first.extend(LONG), Err(Error::LeaseLost)));
    assert!(matches!(first.ack(), Err(Error::LeaseLost)));
    assert!(matches!(second.release(Duration::ZERO), Err(Error::LeaseLost)));
    drop(third);
    assert!(queue.claim(LONG).unwrap().is_none(), "the drop must not release it for the winner");
    winner.ack().unwrap();
    assert!(queue.is_empty().unwrap());
}

#[test]
fn a_late_acknowledgement_counts_if_nobody_else_got_the_message() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["a"]);
    let job = queue.claim(SHORT).unwrap().unwrap();
    thread::sleep(2 * SHORT);
    job.ack().unwrap();
    assert!(queue.is_empty().unwrap());
}

#[test]
fn extending_a_lease_keeps_the_message_hidden() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["a"]);
    let job = queue.claim(SHORT).unwrap().unwrap();
    job.extend(LONG).unwrap();
    thread::sleep(2 * SHORT);
    assert!(queue.claim(LONG).unwrap().is_none());
    job.ack().unwrap();
}

#[test]
fn a_batch_of_claims_is_acknowledged_in_one_go() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["a", "b", "c", "d"]);
    let mut jobs = queue.claim_batch(3, LONG).unwrap();
    assert_eq!(jobs.iter().map(|j| text(j)).collect::<Vec<_>>(), ["a", "b", "c"]);
    drop(jobs.remove(1));
    assert_eq!(queue.ack_batch(&jobs).unwrap(), 2);
    assert_eq!(drain(&queue), ["b", "d"]);
    assert_eq!(queue.ack_batch(&[]).unwrap(), 0);
}

#[test]
fn receipts_acknowledge_only_the_delivery_they_came_from() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["a", "b"]);
    let (_, old) = queue.claim(SHORT).unwrap().unwrap().into_parts();
    thread::sleep(2 * SHORT);
    let (a, new) = queue.claim(LONG).unwrap().unwrap().into_parts();
    assert_eq!(text(&a), "a");
    let (_, b) = queue.claim(LONG).unwrap().unwrap().into_parts();

    assert!(queue.claim(LONG).unwrap().is_none(), "splitting a delivery does not release it");
    assert_eq!(queue.ack_receipts(&[old]).unwrap(), 0);
    assert_eq!(queue.ack_receipts(&[new, b, b, old]).unwrap(), 2);
    assert_eq!(queue.ack_receipts(&[new, b]).unwrap(), 0);
    assert!(queue.is_empty().unwrap());
}

#[test]
fn claims_and_attempts_survive_a_reopen() {
    let temp = Temp::new();
    let queue = queue_of(&temp, &["a", "b"]);
    for _ in 0..3 {
        drop(queue.claim(LONG).unwrap());
    }
    let (_, receipt) = queue.claim(LONG).unwrap().unwrap().into_parts();
    drop(queue);

    let queue = fast().open(temp.path()).unwrap();
    assert_eq!(drain(&queue), ["b"], "the lease still holds");
    assert_eq!(queue.ack_receipts(&[receipt]).unwrap(), 1, "and so does its receipt");
    queue.push("c").unwrap();
    drop(queue.claim(LONG).unwrap());
    drop(queue);
    let queue = fast().open(temp.path()).unwrap();
    assert_eq!(queue.claim(LONG).unwrap().unwrap().attempts(), 2);
}

#[test]
fn thousands_of_messages_can_be_claimed_at_once() {
    let temp = Temp::new();
    let queue = fast().segment_size(4096).open(temp.path()).unwrap();
    let sent: Vec<String> = (0..3000).map(|i| i.to_string()).collect();
    queue.push_batch(&sent).unwrap();
    let mut jobs = queue.claim_batch(usize::MAX, LONG).unwrap();
    assert_eq!(jobs.len(), 3000);
    drop(jobs.split_off(2990));
    drop(queue);
    // Every tenth is acknowledged after a reopen, the others when it is over.
    let queue = fast().open(temp.path()).unwrap();
    let (tenth, rest): (Vec<_>, Vec<_>) = jobs.into_iter().partition(|j| j.id() % 10 == 0);
    assert_eq!(queue.ack_batch(&tenth).unwrap(), 299);
    assert_eq!(drain(&queue), sent[2990..]);
    assert_eq!(queue.verify().unwrap(), 2691);
    assert_eq!(queue.ack_batch(&rest).unwrap(), 2691);
    assert!(queue.is_empty().unwrap());
}

// ---- waiting ----

/// Runs `test` on a shared and on an exclusive queue, which wait differently.
fn shared_and_exclusive(test: fn(Queue)) {
    for exclusive in [false, true] {
        let temp = Temp::new();
        let queue = fast().exclusive(exclusive).open(temp.path()).unwrap();
        must_finish("waiting", move || test(queue));
    }
}

#[test]
fn waiting_ends_when_the_time_is_up() {
    shared_and_exclusive(|queue| {
        let start = Instant::now();
        assert!(queue.pop_timeout(SHORT).unwrap().is_none());
        assert!(queue.claim_timeout(LONG, SHORT).unwrap().is_none());
        assert!(start.elapsed() >= 2 * SHORT);
        assert!(queue.pop_timeout(Duration::ZERO).unwrap().is_none());
    });
}

#[test]
fn waiting_ends_at_once_when_there_is_a_message() {
    shared_and_exclusive(|queue| {
        queue.push_batch(["a", "b", "c"]).unwrap();
        assert_eq!(text(&queue.pop_timeout(Duration::ZERO).unwrap().unwrap()), "a");
        assert_eq!(text(&queue.pop_timeout(Duration::MAX).unwrap().unwrap()), "b");
        let c = queue.claim_timeout(Duration::MAX, Duration::MAX).unwrap().unwrap();
        assert_eq!(text(&c), "c");
        c.ack().unwrap();
    });
}

#[test]
fn a_push_from_another_thread_wakes_those_who_wait() {
    shared_and_exclusive(|queue| {
        let waiters: Vec<_> = (0..3)
            .map(|_| {
                let queue = queue.clone();
                thread::spawn(move || queue.pop_timeout(FOREVER).unwrap().map(|m| text(&m)))
            })
            .collect();
        thread::sleep(SHORT);
        queue.push("a").unwrap();
        queue.push_batch(["b", "c"]).unwrap();
        let mut got: Vec<String> =
            waiters.into_iter().map(|w| w.join().unwrap().expect("woken by a push")).collect();
        got.sort();
        assert_eq!(got, ["a", "b", "c"]);
    });
}

#[test]
fn a_push_through_another_handle_ends_the_wait() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    let waiter = thread::spawn(move || queue.pop_timeout(FOREVER).unwrap().map(|m| text(&m)));
    thread::sleep(SHORT);
    fast().open(temp.path()).unwrap().push("a").unwrap();
    assert_eq!(waiter.join().unwrap().as_deref(), Some("a"));
}

#[test]
fn waiting_ends_when_a_lease_runs_out() {
    shared_and_exclusive(|queue| {
        queue.push("a").unwrap();
        let _late = queue.claim(SHORT).unwrap().unwrap();
        let again = queue.claim_timeout(LONG, FOREVER).unwrap().unwrap();
        assert_eq!(again.attempts(), 2);
        // A release while somebody waits counts too.
        let waiter = queue.clone();
        let waiter = thread::spawn(move || waiter.pop_timeout(FOREVER).unwrap());
        thread::sleep(SHORT);
        again.release(SHORT).unwrap();
        assert_eq!(waiter.join().unwrap().unwrap().attempts(), 3);
    });
}

/// Two consumers wait, one gets the message and dies with it. The other has
/// been waiting since before there was a lease, and has to notice its end.
#[test]
fn a_consumer_that_was_already_waiting_gets_a_message_whose_lease_runs_out() {
    shared_and_exclusive(|queue| {
        let timeout = Duration::from_secs(10);
        let consumers: Vec<_> = (0..2)
            .map(|_| {
                let queue = queue.clone();
                thread::spawn(move || {
                    let job = queue.claim_timeout(SHORT, timeout).unwrap().unwrap();
                    job.into_parts().0.attempts()
                })
            })
            .collect();
        thread::sleep(4 * SHORT);
        let start = Instant::now();
        queue.push("a").unwrap();
        let mut attempts: Vec<u32> = consumers.into_iter().map(|c| c.join().unwrap()).collect();
        attempts.sort();
        assert_eq!(attempts, [1, 2]);
        assert!(start.elapsed() < timeout / 2, "it slept on until its own timeout");
    });
}
