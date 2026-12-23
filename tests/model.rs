//! Random operations through several handles, compared with a simple model.

mod common;

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use common::{Rng, Temp, fast, must_finish};
use pmqueue::{Delivery, Message, NewMessage, Queue};

const LEASE: Duration = Duration::from_secs(600);

#[derive(Clone)]
struct Expected {
    id: u64,
    kind: u32,
    payload: Vec<u8>,
    attempts: u32,
}

/// What the queue should hold.
#[derive(Default)]
struct Model {
    last_id: u64,
    /// Never delivered, in order.
    fresh: VecDeque<Expected>,
    /// Given back. These go first, in the order of the clock, so any may come.
    returned: BTreeMap<u64, Expected>,
    claimed: BTreeMap<u64, Expected>,
}

impl Model {
    fn push(&mut self, kind: u32, payload: Vec<u8>) -> u64 {
        self.last_id += 1;
        self.fresh.push_back(Expected { id: self.last_id, kind, payload, attempts: 0 });
        self.last_id
    }

    /// The queue delivered this message.
    fn take(&mut self, m: &Message) -> Expected {
        let mut want = if self.returned.is_empty() {
            self.fresh.pop_front().expect("the model is empty")
        } else {
            self.returned.remove(&m.id()).expect("one that was given back comes first")
        };
        want.attempts += 1;
        assert_eq!((m.id(), m.kind(), m.attempts()), (want.id, want.kind, want.attempts));
        assert!(m.payload() == want.payload, "{m:?} has another payload");
        want
    }

    fn available(&self) -> usize {
        self.fresh.len() + self.returned.len()
    }

    fn len(&self) -> usize {
        self.available() + self.claimed.len()
    }
}

struct Run {
    rng: Rng,
    temp: Temp,
    handles: Vec<Queue>,
    model: Model,
    jobs: Vec<Delivery>,
}

impl Run {
    fn new(seed: u64) -> Run {
        let temp = Temp::new();
        let handles =
            (0..3).map(|_| fast().segment_size(4096).open(temp.path()).unwrap()).collect();
        Run { rng: Rng::new(seed), temp, handles, model: Model::default(), jobs: Vec::new() }
    }

    fn payload(&mut self) -> (u32, Vec<u8>) {
        let len = [0, 10, 200, 1500, 10_000][self.rng.below(5)];
        (self.rng.next() as u32, self.rng.bytes(len))
    }

    fn step(&mut self) {
        let which = self.rng.below(self.handles.len());
        let queue = self.handles[which].clone();
        let max = 1 + self.rng.below(6);
        match self.rng.below(16) {
            0..4 => {
                let (kind, payload) = self.payload();
                let id = queue.push(NewMessage::new(&payload).kind(kind)).unwrap();
                assert_eq!(id, self.model.push(kind, payload));
            }
            4 => {
                let batch: Vec<_> = (0..self.rng.below(10)).map(|_| self.payload()).collect();
                let new = batch.iter().map(|(kind, p)| NewMessage::new(p).kind(*kind));
                let ids = queue.push_batch(new).unwrap();
                for (id, (kind, payload)) in ids.zip(batch) {
                    assert_eq!(id, self.model.push(kind, payload));
                }
            }
            5..8 => {
                let messages = queue.pop_batch(max).unwrap();
                assert_eq!(messages.len(), max.min(self.model.available()));
                messages.iter().for_each(|m| drop(self.model.take(m)));
            }
            8..11 => {
                let jobs = queue.claim_batch(max, LEASE).unwrap();
                assert_eq!(jobs.len(), max.min(self.model.available()));
                for job in jobs {
                    let taken = self.model.take(&job);
                    self.model.claimed.insert(job.id(), taken);
                    self.jobs.push(job);
                }
            }
            11..13 if !self.jobs.is_empty() => {
                let job = self.jobs.swap_remove(self.rng.below(self.jobs.len()));
                self.model.claimed.remove(&job.id());
                job.ack().unwrap();
            }
            13 if !self.jobs.is_empty() => {
                let job = self.jobs.swap_remove(self.rng.below(self.jobs.len()));
                let message = self.model.claimed.remove(&job.id()).unwrap();
                self.model.returned.insert(job.id(), message);
                drop(job);
            }
            14 => match self.rng.below(3) {
                0 => queue.shrink().unwrap(),
                1 => queue.sync().unwrap(),
                _ => self.handles[which] = fast().open(self.temp.path()).unwrap(),
            },
            _ => {
                let stats = queue.stats().unwrap();
                assert_eq!(
                    stats.in_flight,
                    (self.model.claimed.len() + self.model.returned.len()) as u64
                );
                assert_eq!(stats.ready, self.model.fresh.len() as u64);
                assert_eq!(queue.verify().unwrap(), self.model.len() as u64);
            }
        }
        assert_eq!(queue.len().unwrap(), self.model.len() as u64);
    }
}

#[test]
fn any_sequence_of_operations_on_several_handles_does_what_a_simple_queue_would() {
    for seed in 0..40 {
        must_finish(&format!("seed {seed}"), move || {
            println!("seed {seed}"); // shown if it fails
            let mut run = Run::new(seed);
            for _ in 0..300 {
                run.step();
            }
        });
    }
}
