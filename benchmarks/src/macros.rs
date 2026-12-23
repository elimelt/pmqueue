//! Whole applications: processes that share a queue, jobs that arrive at a
//! fixed rate, a long run with a backlog, and a process that gets killed. See
//! README.md for what each one measures.

use std::io::{BufRead, BufReader, Read, Write};
use std::num::NonZero;
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::engines::{Engine, Handle, Jobs, Opener, Result, open};
use crate::{Run, check_that, payload};

/// Bytes at the start of every message: its stamp, and when it was sent.
const HEAD: usize = 16;
const MIN_SIZE: u64 = 64;
const MAX_SIZE: u64 = 16 << 10;
/// Tells a consumer to stop. Sent once for each, after everything else.
const STOP: u64 = u64::MAX;
/// How long a consumer waits before it takes a missing message for lost.
const LOST: Duration = Duration::from_secs(10);
/// The producer that fills the queue beforehand.
const FILLER: u64 = 0;

/// What a scenario reports. `fields` goes into the JSON as it is.
pub struct Report {
    pub ops: u64,
    pub elapsed: Duration,
    pub fields: String,
}

/// `None` if there is no such scenario here.
pub fn run(run: &Run) -> Option<Result<Report>> {
    Some(match run.scenario.split('@').next()? {
        "processes" => run.processes(),
        "jobs" => run.jobs(),
        "sustained" => run.sustained(),
        "kill" => run.kill(),
        _ => return None,
    })
}

/// What a process started by one of these scenarios does.
pub fn child(run: &Run, role: &str) -> Result<()> {
    let opener = Opener::new(run.engine, &run.file, run.synced())?;
    let (role, id) = role.split_once('-').ok_or("bad role")?;
    let id: u64 = id.parse()?;
    if role == "victim" {
        return run.victim(&opener, id);
    }
    let mut q = opener.jobs()?;
    println!("ready");
    let mut line = String::new();
    std::io::stdin().read_line(&mut line)?;
    let start: u64 = line.trim().parse()?;
    let traffic = Traffic::new(Some(run.size));
    match role {
        "producer" => {
            let pace = run.pace(run.threads as u64, id - 1)?;
            print!("{}", produce(&mut *q, &traffic, id, start, run.secs, pace)?);
        }
        "consumer" => {
            print!("{}", consume(&mut *q, &traffic, run.threads as u64, Duration::ZERO)?.text());
        }
        _ => return Err("bad role".into()),
    }
    Ok(())
}

// ---- messages ----

/// Mixes the bits of a number well (splitmix64).
fn mix(x: u64) -> u64 {
    let x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Wall clock, because processes have to agree on it.
fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as u64)
}

fn stamp(producer: u64, i: u64) -> u64 {
    producer << 40 | i
}

/// Makes and checks messages. The stamp decides the length and all bytes but
/// the time.
struct Traffic {
    noise: Vec<u8>,
    size: Option<usize>,
}

impl Traffic {
    /// With `size` all messages are that long. Without, they have 64 B to
    /// 16 KiB, as many between 64 and 128 B as between 8 and 16 KiB.
    fn new(size: Option<usize>) -> Self {
        Traffic { noise: payload(4096 + size.unwrap_or(MAX_SIZE as usize)), size }
    }

    fn body(&self, stamp: u64) -> &[u8] {
        let r = mix(stamp);
        let size = self.size.unwrap_or_else(|| {
            let doublings =
                (r >> 32) as f64 / (1u64 << 32) as f64 * (MAX_SIZE / MIN_SIZE).ilog2() as f64;
            (MIN_SIZE as f64 * doublings.exp2()) as usize
        });
        let at = r as usize % 4096;
        &self.noise[at..at + size - HEAD]
    }

    fn write(&self, out: &mut Vec<u8>, stamp: u64, time: u64) {
        out.clear();
        out.extend_from_slice(&stamp.to_le_bytes());
        out.extend_from_slice(&time.to_le_bytes());
        if stamp != STOP {
            out.extend_from_slice(self.body(stamp));
        }
    }

    /// The stamp and time of a message, if it is as it was written.
    fn read(&self, message: &[u8]) -> Option<(u64, u64)> {
        let (head, body) = message.split_first_chunk::<HEAD>()?;
        let stamp = u64::from_le_bytes(head[..8].try_into().ok()?);
        let time = u64::from_le_bytes(head[8..].try_into().ok()?);
        let good = if stamp == STOP { body.is_empty() } else { body == self.body(stamp) };
        good.then_some((stamp, time))
    }
}

/// Equal for two sets of messages only if they are the same, order aside.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Tally {
    count: u64,
    sum: u64,
}

impl Tally {
    fn add(&mut self, stamp: u64) {
        self.merge(Tally { count: 1, sum: mix(stamp) });
    }

    fn merge(&mut self, other: Tally) {
        self.count += other.count;
        self.sum = self.sum.wrapping_add(other.sum);
    }
}

/// Checks that messages are intact, and that those of one producer reach this
/// consumer in order.
struct Inbox<'a> {
    traffic: &'a Traffic,
    next: Vec<u64>,
    tally: Tally,
    good: bool,
}

impl<'a> Inbox<'a> {
    fn new(traffic: &'a Traffic, producers: u64) -> Self {
        let next = vec![0; producers as usize + 1];
        Inbox { traffic, next, tally: Tally::default(), good: true }
    }

    /// Returns the stamp and the time.
    fn see(&mut self, message: &[u8]) -> (u64, u64) {
        let Some((stamp, time)) = self.traffic.read(message) else {
            self.good = false;
            return (STOP, 0);
        };
        if stamp != STOP {
            let i = stamp & ((1 << 40) - 1);
            match self.next.get_mut((stamp >> 40) as usize) {
                Some(next) if *next <= i => *next = i + 1,
                _ => self.good = false,
            }
            self.tally.add(stamp);
        }
        (stamp, time)
    }

    fn done(&self) -> Result<Tally> {
        check_that(self.good, "messages are intact and in order")?;
        Ok(self.tally)
    }
}

/// Counts of times in ns, exact to 1%, so that recording one costs nothing
/// that grows with the length of the run.
#[derive(Clone)]
struct Histogram {
    counts: Vec<u64>,
    max: u64,
}

impl Histogram {
    fn new() -> Self {
        Histogram { counts: vec![0; 64 * 128], max: 0 }
    }

    /// 128 buckets for each power of two.
    fn add(&mut self, ns: u64) {
        let shift = 56u32.saturating_sub(ns.leading_zeros());
        self.counts[(shift as usize) * 128 + (ns >> shift) as usize] += 1;
        self.max = self.max.max(ns);
    }

    fn merge(&mut self, other: &Histogram) {
        self.counts.iter_mut().zip(&other.counts).for_each(|(a, b)| *a += b);
        self.max = self.max.max(other.max);
    }

    fn at(&self, q: f64) -> f64 {
        let rank = (self.counts.iter().sum::<u64>() as f64 * q) as u64;
        let mut below = 0;
        for (i, n) in self.counts.iter().enumerate() {
            below += n;
            if below > rank {
                let shift = (i / 128).saturating_sub(1);
                let low = ((i - shift * 128) as u64) << shift;
                return (low + (1 << shift) / 2).min(self.max) as f64;
            }
        }
        self.max as f64
    }

    /// Fields for the JSON, in µs.
    fn fields(&self, prefix: &str) -> String {
        format!(
            ",\"{prefix}p50_us\":{:.2},\"{prefix}p99_us\":{:.2},\"{prefix}max_us\":{:.2}",
            self.at(0.5) / 1e3,
            self.at(0.99) / 1e3,
            self.max as f64 / 1e3
        )
    }
}

// ---- producers and consumers ----

#[derive(Clone, Copy)]
enum Pace {
    /// The next message as soon as the last one is in the queue.
    Flat,
    /// One every `step` ns, the first after `offset`, whatever the queue does.
    Every { offset: u64, step: u64 },
}

/// Pushes from `start` on for `secs`. Returns how many. With a fixed pace a
/// message bears the time at which it was due, so that a wait for the push
/// before it counts.
fn produce(
    q: &mut dyn Jobs,
    traffic: &Traffic,
    id: u64,
    start: u64,
    secs: f64,
    pace: Pace,
) -> Result<u64> {
    let end = start + (secs * 1e9) as u64;
    let mut message = Vec::new();
    std::thread::sleep(Duration::from_nanos(start.saturating_sub(now())));
    for i in 0.. {
        let time = match pace {
            Pace::Flat => now(),
            Pace::Every { offset, step } => start + offset + i * step,
        };
        if time >= end {
            return Ok(i);
        }
        let early = time.saturating_sub(now());
        if early > 0 {
            std::thread::sleep(Duration::from_nanos(early));
        }
        traffic.write(&mut message, stamp(id, i), time);
        q.push(&message)?;
    }
    unreachable!()
}

struct Consumed {
    tally: Tally,
    /// From when a message was sent to when a consumer had it.
    delivered: Histogram,
    /// The same to when it was acknowledged.
    done: Histogram,
    last: u64,
}

impl Consumed {
    fn new() -> Self {
        let tally = Tally::default();
        Consumed { tally, delivered: Histogram::new(), done: Histogram::new(), last: 0 }
    }

    fn merge(&mut self, other: &Consumed) {
        self.tally.merge(other.tally);
        self.delivered.merge(&other.delivered);
        self.done.merge(&other.done);
        self.last = self.last.max(other.last);
    }

    /// One line, for the parent process.
    fn text(&self) -> String {
        let mut out = format!("{} {} {}", self.tally.count, self.tally.sum, self.last);
        for h in [&self.delivered, &self.done] {
            let used = h.counts.iter().enumerate().filter(|(_, n)| **n > 0);
            out += &format!(" {} {}", h.max, used.clone().count());
            used.for_each(|(i, n)| out += &format!(" {i} {n}"));
        }
        out
    }

    fn parse(text: &str) -> Option<Self> {
        let mut words = text.split_whitespace().map(|w| w.parse::<u64>().ok());
        let mut word = || words.next().flatten();
        let mut c = Consumed::new();
        c.tally = Tally { count: word()?, sum: word()? };
        c.last = word()?;
        for h in [&mut c.delivered, &mut c.done] {
            h.max = word()?;
            for _ in 0..word()? {
                let (i, n) = (word()? as usize, word()?);
                *h.counts.get_mut(i)? = n;
            }
        }
        Some(c)
    }
}

/// Claims, works and acknowledges until told to stop.
fn consume(
    q: &mut dyn Jobs,
    traffic: &Traffic,
    producers: u64,
    work: Duration,
) -> Result<Consumed> {
    let mut inbox = Inbox::new(traffic, producers);
    let mut c = Consumed::new();
    loop {
        let mut got = (STOP, 0);
        let ticket = q.claim(LOST, &mut |m| got = inbox.see(m))?.ok_or("no message came")?;
        let (stamp, time) = got;
        if stamp != STOP {
            c.delivered.add(now().saturating_sub(time));
            if !work.is_zero() {
                std::thread::sleep(work);
            }
        }
        q.ack(ticket)?;
        if stamp == STOP {
            c.tally = inbox.done()?;
            return Ok(c);
        }
        c.last = now();
        c.done.add(c.last.saturating_sub(time));
    }
}

/// The parts of a report that all scenarios with consumers share.
fn report(c: &Consumed, pushed: &[u64], start: u64, more: String) -> Result<Report> {
    let mut want = Tally::default();
    for (id, &n) in (1..).zip(pushed) {
        (0..n).for_each(|i| want.add(stamp(id, i)));
    }
    check_that(c.tally == want, "every message came once")?;
    let fields = c.delivered.fields("") + &c.done.fields("done_") + &more;
    let elapsed = Duration::from_nanos(c.last.saturating_sub(start));
    Ok(Report { ops: want.count, elapsed, fields })
}

/// Another process running this program. Killed if it isn't waited for.
struct Process {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Process {
    fn finish(mut self) -> Result<String> {
        let mut text = String::new();
        self.output.read_to_string(&mut text)?;
        check_that(self.child.wait()?.success(), "a child process succeeds")?;
        Ok(text)
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Run {
    /// Starts this program again and waits until it is ready.
    fn spawn(&self, role: &str) -> Result<Process> {
        let mut child = Command::new(std::env::current_exe()?)
            .args(std::env::args_os().skip(1))
            .arg(format!("role={role}"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let input = child.stdin.take().ok_or("no stdin")?;
        let output = BufReader::new(child.stdout.take().ok_or("no stdout")?);
        let mut process = Process { child, input, output };
        let mut line = String::new();
        process.output.read_line(&mut line)?;
        check_that(line == "ready\n", "a child process starts")?;
        Ok(process)
    }

    /// The pace of producer `i` of `n`. All together they make the rate that the
    /// scenario has after its "@", if any.
    fn pace(&self, n: u64, i: u64) -> Result<Pace> {
        let Some((_, rate)) = self.scenario.split_once('@') else { return Ok(Pace::Flat) };
        let step = 1_000_000_000 / rate.parse::<NonZero<u64>>()?;
        Ok(Pace::Every { offset: i * step, step: n * step })
    }

    /// `threads` producers and as many consumers, each a process of its own.
    fn processes(&self) -> Result<Report> {
        let mut q = Opener::new(self.engine, &self.file, self.synced())?.jobs()?;
        let traffic = Traffic::new(Some(self.size));
        let spawn = |role: &str| -> Result<Vec<Process>> {
            (1..=self.threads).map(|i| self.spawn(&format!("{role}-{i}"))).collect()
        };
        let mut consumers = spawn("consumer")?;
        let mut producers = spawn("producer")?;
        let start = now() + 20_000_000;
        for p in consumers.iter_mut().chain(&mut producers) {
            writeln!(p.input, "{start}")?;
        }
        let mut pushed = vec![];
        for p in producers {
            pushed.push(p.finish()?.parse()?);
        }
        let mut stop = Vec::new();
        traffic.write(&mut stop, STOP, 0);
        for _ in 0..self.threads {
            q.push(&stop)?;
        }
        let mut all = Consumed::new();
        for c in consumers {
            all.merge(&Consumed::parse(&c.finish()?).ok_or("bad output from a consumer")?);
        }
        report(&all, &pushed, start, String::new())
    }

    /// Jobs arrive at a fixed rate, by 4 threads. `threads` workers take
    /// 1 ms for each.
    fn jobs(&self) -> Result<Report> {
        const PRODUCERS: u64 = 4;
        let opener = Opener::new(self.engine, &self.file, self.synced())?;
        let traffic = &Traffic::new(Some(self.size));
        let handles = |n: usize| (0..n).map(|_| opener.jobs()).collect::<Result<Vec<_>>>();
        let (producers, workers) = (handles(PRODUCERS as usize)?, handles(self.threads)?);
        let mut q = opener.jobs()?;
        let start = now() + 20_000_000;
        std::thread::scope(|s| {
            let workers: Vec<_> = workers
                .into_iter()
                .map(|mut q| {
                    s.spawn(move || consume(&mut *q, traffic, PRODUCERS, Duration::from_millis(1)))
                })
                .collect();
            let producers: Vec<_> = (0..PRODUCERS)
                .zip(producers)
                .map(|(i, mut q)| {
                    s.spawn(move || {
                        let pace = self.pace(PRODUCERS, i)?;
                        produce(&mut *q, traffic, i + 1, start, self.secs, pace)
                    })
                })
                .collect();
            let mut pushed = vec![];
            for p in producers {
                pushed.push(p.join().map_err(|_| "a producer panicked")??);
            }
            let mut stop = Vec::new();
            traffic.write(&mut stop, STOP, 0);
            for _ in 0..self.threads {
                q.push(&stop)?;
            }
            let mut all = Consumed::new();
            for w in workers {
                all.merge(&w.join().map_err(|_| "a worker panicked")??);
            }
            // How long after the last arrival it took to finish everything.
            let late = (all.last as f64 - start as f64) / 1e9 - self.secs;
            report(&all, &pushed, start, format!(",\"late_ms\":{:.1}", late.max(0.0) * 1e3))
        })
    }

    /// Fills the queue with `backlog` messages and puts them on disk.
    fn fill(
        &self,
        traffic: &Traffic,
        tally: &mut Tally,
        mut push: impl FnMut(&[Vec<u8>]) -> Result<()>,
    ) -> Result<()> {
        let mut messages = vec![Vec::new(); 32];
        for from in (0..self.backlog).step_by(messages.len()) {
            let n = messages.len().min((self.backlog - from) as usize);
            for (i, m) in (from..).zip(&mut messages[..n]) {
                traffic.write(m, stamp(FILLER, i), now());
                tally.add(stamp(FILLER, i));
            }
            push(&messages[..n])?;
        }
        Ok(())
    }

    /// Threads that each push one message and pop one, in turn, on top of a
    /// backlog. Sizes are mixed.
    fn sustained(&self) -> Result<Report> {
        let traffic = &Traffic::new(None);
        let mut pushed = Tally::default();
        let mut q = open(self.engine, &self.file, false)?;
        self.fill(traffic, &mut pushed, |m| q.push_batch(m))?;
        q.sync()?;
        drop(q);

        let opener = Opener::new(self.engine, &self.file, self.synced())?;
        let mut handles = vec![];
        for _ in 0..self.threads {
            handles.push(opener.handle()?);
        }
        let producers = self.threads as u64;
        let barrier = &Barrier::new(self.threads + 1);
        let (pairs, stop) = (&AtomicU64::new(0), &AtomicBool::new(false));
        type Side = (Tally, Tally, Histogram);
        let work = move |id: u64, q: &mut dyn Handle| -> Result<Side> {
            let (mut pushed, mut times) = (Tally::default(), Histogram::new());
            let mut inbox = Inbox::new(traffic, producers);
            let mut message = Vec::new();
            barrier.wait();
            for i in 0.. {
                if stop.load(Relaxed) {
                    break;
                }
                traffic.write(&mut message, stamp(id, i), 0);
                let begin = Instant::now();
                q.push(&message)?;
                times.add(begin.elapsed().as_nanos() as u64);
                pushed.add(stamp(id, i));
                let begin = Instant::now();
                let n = q.pop(&mut |m| _ = inbox.see(m))?;
                times.add(begin.elapsed().as_nanos() as u64);
                check_that(n == 1, "the backlog is there")?;
                pairs.fetch_add(1, Relaxed);
            }
            Ok((pushed, inbox.done()?, times))
        };

        let (mut series, mut sizes) = (vec![], vec![]);
        let mut popped = Tally::default();
        let mut times = Histogram::new();
        let mut elapsed = Duration::ZERO;
        std::thread::scope(|s| -> Result<()> {
            let workers: Vec<_> =
                (1..).zip(handles).map(|(id, mut q)| s.spawn(move || work(id, &mut *q))).collect();
            barrier.wait();
            let (start, mut before) = (Instant::now(), 0);
            for second in 1..=self.secs.ceil() as u32 {
                let next = Duration::from_secs(1) * second;
                std::thread::sleep(next.saturating_sub(start.elapsed()));
                let n = pairs.load(Relaxed);
                series.push(n - before);
                before = n;
                sizes.push(file_size(&self.file)?);
                if workers.iter().any(|w| w.is_finished()) {
                    break;
                }
            }
            elapsed = start.elapsed();
            stop.store(true, Relaxed);
            for w in workers {
                let side = w.join().map_err(|_| "a thread panicked")??;
                pushed.merge(side.0);
                popped.merge(side.1);
                times.merge(&side.2);
            }
            Ok(())
        })?;
        drop(opener);

        let file = file_size(&self.file)?;
        let mut live = 0;
        let mut rest = Inbox::new(traffic, producers);
        open(self.engine, &self.file, false)?.read_all(&mut |m| {
            live += m.len();
            rest.see(m);
        })?;
        popped.merge(rest.done()?);
        check_that(rest.tally.count == self.backlog, "the backlog is as long as before")?;
        check_that(popped == pushed, "every message came once")?;

        let ops = series.iter().sum();
        let peak = sizes.iter().max().unwrap_or(&file);
        let fields = format!(
            "{},\"per_sec\":{series:?},\"file_bytes\":{file},\"peak_file_bytes\":{peak},\
             \"live_bytes\":{live}",
            times.fields("")
        );
        Ok(Report { ops, elapsed, fields })
    }

    /// Threads that push one message, claim one and acknowledge it, in turn,
    /// and tell the parent about each step once it is done.
    fn victim(&self, opener: &Opener, round: u64) -> Result<()> {
        let traffic = &Traffic::new(Some(self.size));
        let threads = self.threads as u64;
        let mut handles = vec![];
        for _ in 0..threads {
            handles.push(opener.jobs()?);
        }
        // A line reaches the pipe in one write, so nobody is told half of it.
        println!("ready");
        let work = |id: u64, q: &mut dyn Jobs| -> Result<()> {
            let mut message = Vec::new();
            for i in 0.. {
                traffic.write(&mut message, stamp(id, i), 0);
                q.push(&message)?;
                println!("{} {}", PUSHED, stamp(id, i));
                let mut got = None;
                let ticket = q.claim(LOST, &mut |m| got = traffic.read(m))?;
                let (ticket, (stamp, _)) = ticket.zip(got).ok_or("lost or damaged")?;
                println!("{CLAIMED} {stamp}");
                q.ack(ticket)?;
                println!("{ACKED} {stamp}");
            }
            Ok(())
        };
        std::thread::scope(|s| {
            let work = &work;
            let workers: Vec<_> = (round * threads + 1..)
                .zip(handles)
                .map(|(id, mut q)| s.spawn(move || work(id, &mut *q)))
                .collect();
            for w in workers {
                w.join().map_err(|_| "a thread panicked")??;
            }
            Ok(())
        })
    }

    /// Kills a process that uses the queue, and measures how long it takes to
    /// open the queue and claim a message. Several times on the same file.
    fn kill(&self) -> Result<Report> {
        const ROUNDS: u64 = 5;
        let traffic = Traffic::new(Some(self.size));
        let mut q = Opener::new(self.engine, &self.file, false)?.jobs()?;
        self.fill(&traffic, &mut Tally::default(), |m| q.push_batch(m))?;
        q.sync()?;
        drop(q);

        let mut events: Vec<(u8, u64)> =
            (0..self.backlog).map(|i| (PUSHED, stamp(FILLER, i))).collect();
        let mut times = Histogram::new();
        let mut elapsed = Duration::ZERO;
        for round in 0..ROUNDS {
            let mut victim = self.spawn(&format!("victim-{round}"))?;
            let start = Instant::now();
            // The pipe has to be read all the time, or the victim waits for us.
            let output = std::thread::scope(|s| {
                let child = &mut victim.child;
                let output = &mut victim.output;
                let reader = s.spawn(move || {
                    let mut text = String::new();
                    output.read_to_string(&mut text).map(|_| text)
                });
                std::thread::sleep(Duration::from_secs_f64(self.secs / ROUNDS as f64));
                let alive = matches!(child.try_wait(), Ok(None));
                child.kill()?;
                elapsed += start.elapsed();
                child.wait()?;
                check_that(alive, "the victim runs until it is killed")?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                    reader.join().map_err(|_| "the reader panicked")??,
                )
            })?;
            events.extend(output.lines().filter_map(|l| {
                let (what, stamp) = l.split_once(' ')?;
                Some((what.parse().ok()?, stamp.parse().ok()?))
            }));

            let start = Instant::now();
            let opener = Opener::new(self.engine, &self.file, self.synced())?;
            let mut good = false;
            let ticket = opener.jobs()?.claim(LOST, &mut |m| good = traffic.read(m).is_some())?;
            times.add(start.elapsed().as_nanos() as u64);
            check_that(ticket.is_some() && good, "there is a message after the crash")?;
        }

        let left = self.left_after(&traffic)?;
        let in_doubt = ROUNDS as usize * self.threads;
        check_kill(&mut events, left, in_doubt)?;
        let pushed = events.iter().filter(|e| e.0 == PUSHED).count() as u64 - self.backlog;
        let fields = format!("{},\"kills\":{ROUNDS}", times.fields("reopen_"));
        Ok(Report { ops: pushed, elapsed, fields })
    }

    /// The stamps of all messages in the queue, leased ones included.
    fn left_after(&self, traffic: &Traffic) -> Result<Vec<u64>> {
        // Opening it like this ends all leases.
        let engine = if self.engine == Engine::Pmqueue { Engine::PmqueueExcl } else { self.engine };
        let (mut left, mut good) = (vec![], true);
        Opener::new(engine, &self.file, false)?.jobs()?.read_all(
            &mut |m| match traffic.read(m) {
                Some((stamp, _)) => left.push(stamp),
                None => good = false,
            },
        )?;
        check_that(good, "messages are intact after the crash")?;
        Ok(left)
    }
}

const PUSHED: u8 = 0;
const CLAIMED: u8 = 1;
const ACKED: u8 = 2;

/// Compares what the victims said with what is `left`. For the last step of
/// each thread, at most `in_doubt` in all, the word may not have got out.
fn check_kill(events: &mut [(u8, u64)], mut left: Vec<u64>, in_doubt: usize) -> Result<()> {
    left.sort_unstable();
    check_that(left.windows(2).all(|w| w[0] != w[1]), "no message is there twice")?;
    events.sort_unstable();
    let all = |what: u8, stamp: u64| events.binary_search(&(what, stamp)).is_ok();
    let is_left = |stamp: u64| left.binary_search(&stamp).is_ok();

    let (mut unsaid_acks, mut lost, mut back) = (0, 0, 0);
    for &(what, stamp) in events.iter() {
        match what {
            PUSHED if !is_left(stamp) && !all(CLAIMED, stamp) => lost += 1,
            CLAIMED if !is_left(stamp) && !all(ACKED, stamp) => unsaid_acks += 1,
            ACKED if is_left(stamp) => back += 1,
            _ => {}
        }
    }
    let unsaid_pushes = left.iter().filter(|&&s| !all(PUSHED, s)).count();
    check_that(lost == 0, &format!("no acknowledged push is missing, but {lost} are"))?;
    check_that(back == 0, &format!("no acknowledged message is back, but {back} are"))?;
    check_that(unsaid_acks <= in_doubt, "what was claimed is there or acknowledged")?;
    check_that(unsaid_pushes <= in_doubt, "nothing is there that nobody pushed")
}

/// The size of a queue with all the files that belong to it.
fn file_size(path: &Path) -> Result<u64> {
    let mut size = std::fs::metadata(path)?.len();
    for suffix in ["-wal", "-shm"] {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        size += std::fs::metadata(name).map_or(0, |m| m.len());
    }
    Ok(size)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_is_exact_to_a_percent() {
        for ns in (0..64).flat_map(|b| [1u64 << b, (1 << b) + (1 << b) / 3, u64::MAX >> b]) {
            let mut h = Histogram::new();
            h.add(ns);
            h.max = u64::MAX;
            assert!((h.at(0.5) - ns as f64).abs() <= ns as f64 / 100.0, "{ns}: {}", h.at(0.5));
        }
    }

    #[test]
    fn children_report_what_they_saw() {
        let mut c = Consumed::new();
        [3, 700, 700, 1 << 40].iter().for_each(|&ns| c.delivered.add(ns));
        c.done.add(9);
        c.tally.add(5);
        c.last = 77;
        let d = Consumed::parse(&c.text()).unwrap();
        assert_eq!((d.tally, d.last), (c.tally, 77));
        assert_eq!((d.delivered.counts, d.delivered.max), (c.delivered.counts, 1 << 40));
        assert_eq!((d.done.counts, d.done.max), (c.done.counts, 9));
    }

    #[test]
    fn kill_check_notices_what_is_wrong() {
        let check = |events: &[(u8, u64)], left: &[u64]| {
            check_kill(&mut events.to_vec(), left.to_vec(), 1).is_ok()
        };
        assert!(check(&[(PUSHED, 1), (PUSHED, 2), (CLAIMED, 1), (ACKED, 1)], &[2]));
        assert!(
            check(&[(PUSHED, 1), (CLAIMED, 1)], &[]),
            "acknowledged, but killed before it said"
        );
        assert!(check(&[(PUSHED, 1)], &[1, 2]), "pushed, but killed before it said");
        assert!(!check(&[(PUSHED, 1), (PUSHED, 2)], &[2]), "lost");
        assert!(!check(&[(PUSHED, 1), (CLAIMED, 1), (ACKED, 1)], &[1]), "back");
        assert!(!check(&[(PUSHED, 1)], &[1, 1]), "twice");
        assert!(!check(&[(PUSHED, 1)], &[1, 2, 3]), "from nowhere");
    }

    #[test]
    fn traffic_notices_damage() {
        let traffic = Traffic::new(None);
        let mut message = Vec::new();
        for i in 0..2000 {
            traffic.write(&mut message, stamp(3, i), 5);
            assert!((MIN_SIZE..MAX_SIZE).contains(&(message.len() as u64)));
            assert_eq!(traffic.read(&message), Some((stamp(3, i), 5)));
        }
        *message.last_mut().unwrap() ^= 1;
        assert_eq!(traffic.read(&message), None);
    }
}
