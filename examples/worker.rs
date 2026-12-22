//! Two producers and two workers in one process. Each job is tried up to three
//! times, with a growing delay in between.
//!
//! Run with `cargo run --example worker`.

use std::thread;
use std::time::Duration;

use pmqueue::{Delivery, Queue};

const LEASE: Duration = Duration::from_secs(30);

fn work(job: &Delivery) -> Result<(), String> {
    let text = String::from_utf8_lossy(job.payload());
    // Every fifth job fails the first time.
    if job.id().is_multiple_of(5) && job.attempts() == 1 {
        return Err(format!("{text} needs another try"));
    }
    println!("done: {text}");
    Ok(())
}

fn worker(queue: &Queue) -> pmqueue::Result<()> {
    // Stops once nothing has come in for a second.
    while let Some(job) = queue.claim_timeout(LEASE, Duration::from_secs(1))? {
        match work(&job) {
            Ok(()) => job.ack()?,
            Err(why) if job.attempts() < 3 => {
                println!("{why}");
                job.release(Duration::from_millis(100 << job.attempts()))?;
            }
            Err(why) => {
                println!("giving up: {why}");
                job.ack()?;
            }
        }
    }
    Ok(())
}

fn main() -> pmqueue::Result<()> {
    let path = std::env::temp_dir().join("pmqueue-example.pmq");
    let queue = Queue::open(&path)?;
    thread::scope(|s| {
        for producer in ["a", "b"] {
            let queue = &queue;
            s.spawn(move || {
                for i in 0..10 {
                    queue.push(&format!("job {producer}{i}")).expect("push");
                }
            });
        }
        for _ in 0..2 {
            s.spawn(|| worker(&queue).expect("worker"));
        }
    });
    println!("{:?}", queue.stats()?);
    std::fs::remove_file(path)?;
    Ok(())
}
