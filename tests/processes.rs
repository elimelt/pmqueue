//! Several processes on one file, and processes that are killed while they use
//! it. The other processes are this test program again: `Child` runs it so that
//! it executes only `child_process`, which plays the part it is told to.

mod common;

use std::collections::{BTreeSet, HashMap};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::thread::JoinHandle;
use std::time::Duration;

use common::{FOREVER, Rng, Temp, drain, fast, text};
use pmqueue::{Durability, Error, Options, Queue};

const LONG: Duration = Duration::from_secs(3600);
/// Marks the lines that are for the parent, not output of the test harness.
const MARK: &str = "@ ";

// ---- the child ----

/// Not a test: the entry point of child processes. Does nothing when run as part
/// of the tests.
#[test]
fn child_process() {
    let Ok(part) = std::env::var("PMQUEUE_TEST_PART") else { return };
    let path = std::env::var("PMQUEUE_TEST_FILE").unwrap();
    let name = std::env::var("PMQUEUE_TEST_NAME").unwrap();
    println!(); // the harness leaves an unfinished line
    match part.as_str() {
        "produce" => produce(&path, &name),
        "consume" => consume(&path),
        "work until killed" => work_until_killed(&path, &name),
        "claim and hang" => claim_and_hang(&path),
        "hold exclusively" => hold_exclusively(&path),
        _ => panic!("no such part: {part}"),
    }
}

/// Tells the parent something. Once this returns, a kill can't unsay it.
fn say(what: &str, message: &str) {
    let mut out = std::io::stdout().lock();
    out.write_all(format!("{MARK}{what} {message}\n").as_bytes()).unwrap();
    out.flush().unwrap();
}

const PER_PRODUCER: usize = 300;

fn produce(path: &str, name: &str) {
    let queue = fast().open(path).unwrap();
    for i in 0..PER_PRODUCER / 3 {
        queue.push(&format!("{name}-{}", 3 * i)).unwrap();
        let pair = [3 * i + 1, 3 * i + 2].map(|i| format!("{name}-{i}"));
        queue.push_batch(&pair).unwrap();
    }
}

fn consume(path: &str) {
    let queue = fast().open(path).unwrap();
    loop {
        let message = queue.pop_timeout(FOREVER).unwrap().expect("a message or the end");
        if message.payload() == b"end" {
            return;
        }
        say("popped", &text(&message));
    }
}

/// Does random things, and says so right after each.
fn work_until_killed(path: &str, name: &str) {
    let seed = name.bytes().fold(0, |s, b| s * 31 + u64::from(b));
    let mut rng = Rng::new(seed);
    let level = [Durability::Os, Durability::Full][rng.below(2)];
    let queue = fast().segment_size(4096).durability(level).open(path).unwrap();
    for i in 0.. {
        match rng.below(8) {
            0..4 => {
                let message = format!("{name}-{i}{}", ".".repeat(rng.below(200)));
                queue.push(&message).unwrap();
                say("pushed", &message);
            }
            4 => {
                let batch = [0, 1, 2].map(|k| format!("{name}-{i}-{k}"));
                queue.push_batch(&batch).unwrap();
                say("pushed", &batch.join(" "));
            }
            5 => {
                if let Some(message) = queue.pop().unwrap() {
                    say("popped", &text(&message));
                }
            }
            n => {
                let Some(job) = queue.claim(LONG).unwrap() else { continue };
                say("claimed", &text(&job));
                if n == 6 {
                    let (message, receipt) = job.into_parts();
                    say("acking", &text(&message));
                    assert_eq!(queue.ack_receipts(&[receipt]).unwrap(), 1);
                    say("acked", &text(&message));
                } else {
                    job.into_parts();
                }
            }
        }
    }
}

fn claim_and_hang(path: &str) {
    let queue = fast().open(path).unwrap();
    let job = queue.claim(Duration::from_millis(500)).unwrap().unwrap();
    say("claimed", &text(&job));
    std::thread::sleep(LONG);
}

fn hold_exclusively(path: &str) {
    let queue = fast().exclusive(true).open(path).unwrap();
    queue.push("from the child").unwrap();
    say("holding", "");
    std::thread::sleep(LONG);
}

// ---- the parent ----

struct Child {
    process: std::process::Child,
    lines: Receiver<(String, String)>,
    reader: JoinHandle<()>,
}

impl Child {
    fn start(part: &str, path: &Path, name: &str) -> Child {
        let mut process = Command::new(std::env::current_exe().unwrap())
            .args(["child_process", "--exact", "--nocapture", "--test-threads=1"])
            .env("PMQUEUE_TEST_PART", part)
            .env("PMQUEUE_TEST_FILE", path)
            .env("PMQUEUE_TEST_NAME", name)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut out = BufReader::new(process.stdout.take().unwrap());
        let (tx, lines) = channel();
        let reader = std::thread::spawn(move || {
            let mut line = String::new();
            while out.read_line(&mut line).unwrap() > 0 {
                // A kill can cut the last line off.
                let whole = line.strip_prefix(MARK).and_then(|l| l.strip_suffix('\n'));
                if let Some((what, message)) = whole.and_then(|l| l.split_once(' ')) {
                    let _ = tx.send((what.into(), message.into()));
                }
                line.clear();
            }
        });
        Child { process, lines, reader }
    }

    /// The next thing the child says.
    fn hear(&self) -> (String, String) {
        self.lines.recv_timeout(FOREVER).expect("the child should have said something")
    }

    /// Kills the child with SIGKILL and returns the rest of what it said.
    fn kill(mut self) -> Vec<(String, String)> {
        assert!(self.process.try_wait().unwrap().is_none(), "the child ended before its time");
        self.process.kill().unwrap();
        self.process.wait().unwrap();
        self.reader.join().unwrap();
        self.lines.try_iter().collect()
    }

    /// Waits for the child to finish and returns the rest of what it said.
    fn finish(mut self) -> Vec<(String, String)> {
        self.reader.join().unwrap();
        assert!(self.process.wait().unwrap().success(), "the child failed");
        self.lines.try_iter().collect()
    }
}

#[test]
fn processes_share_a_queue_without_losing_or_repeating_anything() {
    let temp = Temp::new();
    let path = temp.path();
    let queue = fast().segment_size(4096).open(&path).unwrap();
    let consumers = [(); 3].map(|()| Child::start("consume", &path, ""));
    let producers = ["a", "b", "c"].map(|name| Child::start("produce", &path, name));
    for producer in producers {
        producer.finish();
    }
    queue.push_batch(["end"; 3]).unwrap();

    let mut all = Vec::new();
    for consumer in consumers {
        let mut last: HashMap<String, usize> = HashMap::new();
        for (_, message) in consumer.finish() {
            let (producer, i) = message.split_once('-').unwrap();
            let i: usize = i.parse().unwrap();
            let before = last.insert(producer.into(), i);
            assert!(before < Some(i), "{producer}: {i} came after {before:?}");
            all.push(message);
        }
    }
    all.sort();
    let mut want: Vec<String> = ["a", "b", "c"]
        .iter()
        .flat_map(|name| (0..PER_PRODUCER).map(move |i| format!("{name}-{i}")))
        .collect();
    want.sort();
    assert!(all == want, "got {} messages, not the {} that were sent", all.len(), want.len());
    assert!(queue.is_empty().unwrap());
}

/// What is known from what the children said.
#[derive(Default)]
struct Ledger {
    /// Pushed, and not known to be gone.
    present: BTreeSet<String>,
    /// Popped or acknowledged.
    gone: BTreeSet<String>,
    /// Claimed in this round, and not known to be acknowledged.
    claimed: BTreeSet<String>,
    /// Of those, the ones whose child may have been killed after acknowledging.
    unsure: BTreeSet<String>,
}

impl Ledger {
    fn note(&mut self, what: &str, message: &str) {
        for message in message.split(' ').map(String::from) {
            match what {
                // Another child may have popped it, and said so, before.
                "pushed" if self.gone.contains(&message) => {}
                "pushed" => drop(self.present.insert(message)),
                "claimed" => drop(self.claimed.insert(message)),
                "acking" => drop(self.unsure.insert(message)),
                "popped" | "acked" => {
                    self.present.remove(&message);
                    self.unsure.remove(&message);
                    self.claimed.remove(&message);
                    assert!(self.gone.insert(message.clone()), "{message} was taken twice");
                }
                _ => panic!("what is {what}?"),
            }
        }
    }
}

#[test]
fn nothing_is_lost_or_undone_when_processes_are_killed_at_random_moments() {
    const ROUNDS: usize = 40;
    const CHILDREN: usize = 3;
    let temp = Temp::new();
    let path = temp.path();
    let seed = std::process::id().into();
    println!("seed {seed}"); // shown if it fails
    let mut rng = Rng::new(seed);
    let mut ledger = Ledger::default();
    let mut total = 0;
    for round in 0..ROUNDS {
        let mut children: Vec<Child> = (0..CHILDREN)
            .map(|c| Child::start("work until killed", &path, &format!("r{round}c{c}")))
            .collect();
        let mut heard = Vec::new();
        while !children.is_empty() {
            let child = children.swap_remove(rng.below(children.len()));
            heard.extend((0..rng.below(40)).map(|_| child.hear()));
            std::thread::sleep(Duration::from_micros(rng.below(2000) as u64));
            heard.extend(child.kill());
        }
        total += heard.len();
        heard.iter().for_each(|(what, message)| ledger.note(what, message));

        // Nobody is left who could hold a lease.
        let queue = fast().exclusive(true).open(&path).unwrap();
        check_after_kill(&queue, &mut ledger, CHILDREN, round);
        // Start over now and then, so that the backlog has many lengths.
        if round % 5 == 4 {
            let left = drain(&queue);
            left.iter().for_each(|message| ledger.note("popped", message));
            assert!(ledger.present.is_empty());
        }
    }
    assert!(total > ROUNDS * CHILDREN, "the children did next to nothing");
}

/// Compares what is in the queue with what the killed children said.
fn check_after_kill(queue: &Queue, ledger: &mut Ledger, children: usize, round: usize) {
    let jobs = queue.claim_batch(usize::MAX, LONG).unwrap();
    assert_eq!(jobs.len() as u64, queue.verify().unwrap());
    let found: BTreeSet<String> = jobs.iter().map(|j| text(j)).collect();
    assert_eq!(found.len(), jobs.len(), "round {round}: a message is there twice");

    let back: Vec<_> = found.intersection(&ledger.gone).collect();
    assert!(back.is_empty(), "round {round}: taken, and there again: {back:?}");

    // A child that is killed after it took a message, and before it could say
    // so, took it all the same. That is one message for each child at most.
    let lost: Vec<String> = ledger.present.difference(&found).cloned().collect();
    let unexplained: Vec<_> = lost.iter().filter(|m| !ledger.unsure.contains(*m)).collect();
    assert!(unexplained.len() <= children, "round {round}: lost {unexplained:?}");
    // It didn't take one that somebody had claimed, though.
    for message in unexplained {
        assert!(!ledger.claimed.contains(message), "round {round}: lost claimed {message}");
    }

    for job in &jobs {
        if ledger.claimed.contains(&text(job)) {
            assert!(job.attempts() > 1, "round {round}: claimed before, but {job:?}");
        }
    }
    ledger.gone.extend(lost);
    ledger.present = found;
    ledger.claimed.clear();
    ledger.unsure.clear();
    // The jobs are dropped here, which gives the messages back.
}

#[test]
fn a_message_claimed_by_a_killed_process_is_delivered_again_when_its_lease_ends() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    queue.push_batch(["job", "next"]).unwrap();
    let child = Child::start("claim and hang", &temp.path(), "");
    assert_eq!(child.hear(), ("claimed".into(), "job".into()));
    child.kill();
    let mut got = [(); 2].map(|()| {
        let job = queue.claim_timeout(LONG, FOREVER).unwrap().unwrap();
        let result = (text(&job), job.attempts());
        job.ack().unwrap();
        result
    });
    got.sort();
    assert_eq!(got, [("job".into(), 2), ("next".into(), 1)]);
    assert!(queue.is_empty().unwrap());
}

#[test]
fn a_killed_process_does_not_leave_the_file_locked() {
    let temp = Temp::new();
    let child = Child::start("hold exclusively", &temp.path(), "");
    child.hear();
    let impatient = Options::new().busy_timeout(Duration::from_millis(20));
    assert!(matches!(impatient.open(temp.path()), Err(Error::Busy)));
    child.kill();
    assert_eq!(drain(&fast().open(temp.path()).unwrap()), ["from the child"]);
}
