//! Runs one scenario on one engine once, and prints the result as one line of
//! JSON. `run.sh` and `macro.sh` call this for every combination; see README.md.

mod engines;
mod macros;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Barrier, OnceLock};
use std::time::{Duration, Instant};

use engines::{Engine, Handle, Opener, Result, open};

const BATCH: usize = 64;

struct Run {
    engine: Engine,
    scenario: String,
    durability: String,
    size: usize,
    threads: usize,
    ops: usize,
    /// How long the scenarios in `macros` run.
    secs: f64,
    /// Messages in the queue beforehand, for the scenarios in `macros`.
    backlog: u64,
    file: PathBuf,
}

/// What was measured: the whole timed part, and for some scenarios each step.
struct Timing {
    ops: usize,
    elapsed: Duration,
    samples: Vec<u64>,
}

impl Timing {
    fn new(ops: usize, elapsed: Duration) -> Self {
        Timing { ops, elapsed, samples: vec![] }
    }
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args == ["versions"] {
        // ab.sh sets this when it builds, to tell its two programs apart.
        let build = option_env!("PMQUEUE_BENCH_BUILD").unwrap_or("");
        println!("{{\"sqlite\":\"{}\",\"build\":\"{build}\"}}", rusqlite::version());
        return Ok(());
    }
    let args: HashMap<&str, &str> = args.iter().filter_map(|a| a.split_once('=')).collect();
    let get = |key: &str| args.get(key).copied().ok_or(format!("missing {key}="));
    let run = Run {
        engine: Engine::parse(get("engine")?)?,
        scenario: get("scenario")?.to_owned(),
        durability: get("durability")?.to_owned(),
        size: get("size")?.parse()?,
        threads: get("threads")?.parse()?,
        ops: args.get("ops").map_or(Ok(0), |n| n.parse())?,
        secs: args.get("secs").map_or(Ok(1.0), |n| n.parse())?,
        backlog: args.get("backlog").map_or(Ok(0), |n| n.parse())?,
        file: Path::new(get("dir")?).join("bench.queue"),
    };
    if let Some(role) = args.get("role") {
        return macros::child(&run, role);
    }
    let (ops, elapsed, fields) = match macros::run(&run) {
        Some(report) => {
            let r = report?;
            (r.ops, r.elapsed, r.fields)
        }
        None => {
            check_that(run.ops > 0, "ops= is given")?;
            let t = run.go()?;
            (t.ops as u64, t.elapsed, percentiles(t.samples))
        }
    };
    println!(
        "{{\"engine\":\"{}\",\"scenario\":\"{}\",\"durability\":\"{}\",\"size\":{},\
         \"threads\":{},\"trial\":{},\"ops\":{ops},\"elapsed_ns\":{},\"ops_per_sec\":{:.1}{fields}}}",
        get("engine")?,
        run.scenario,
        run.durability,
        run.size,
        run.threads,
        get("trial")?,
        elapsed.as_nanos(),
        ops as f64 / elapsed.as_secs_f64(),
    );
    Ok(())
}

/// Fields for the JSON, if there are any samples.
fn percentiles(mut samples: Vec<u64>) -> String {
    samples.sort_unstable();
    let Some(max) = samples.last() else { return String::new() };
    let at = |q: f64| samples[(samples.len() as f64 * q) as usize] as f64 / 1e3;
    let max = *max as f64 / 1e3;
    format!(",\"p50_us\":{:.2},\"p99_us\":{:.2},\"max_us\":{max:.2}", at(0.5), at(0.99))
}

impl Run {
    fn go(&self) -> Result<Timing> {
        match self.scenario.as_str() {
            "push1" => self.push(1),
            "push64" => self.push(BATCH),
            "pop1" => self.take(1, |q, f| q.pop(f)),
            "pop64" => self.take(BATCH, |q, f| q.pop_batch(BATCH, f)),
            "claim1" => self.take(1, |q, f| q.claim_ack(1, f)),
            "claim64" => self.take(BATCH, |q, f| q.claim_ack(BATCH, f)),
            "roundtrip" => self.roundtrip(),
            "mt-push1" => self.push_threads(),
            "mt-pop1" => self.pop_threads(),
            "open5k" => self.open(5_000),
            "open200k" => self.open(200_000),
            other => Err(format!("unknown scenario {other}").into()),
        }
    }

    fn synced(&self) -> bool {
        self.durability != "none"
    }

    fn push(&self, batch: usize) -> Result<Timing> {
        check_that(self.ops.is_multiple_of(batch), "ops is a multiple of the batch")?;
        let base = payload(self.size);
        let mut payloads = vec![base.clone(); batch];
        let mut q = open(self.engine, &self.file, self.synced())?;
        let start = Instant::now();
        let mut i = 0;
        while i < self.ops {
            for p in &mut payloads {
                stamp(p, i as u64);
                i += 1;
            }
            if batch == 1 { q.push(&payloads[0])? } else { q.push_batch(&payloads)? }
        }
        let elapsed = start.elapsed();
        drop(q);

        let mut check = Check::new(&base, self.ops);
        open(self.engine, &self.file, false)?.read_all(&mut |p| check.see(p))?;
        check.done()?;
        Ok(Timing::new(self.ops, elapsed))
    }

    /// Fills the queue with commits of `batch`, puts it on disk and closes it.
    fn prefill(&self, count: usize, batch: usize) -> Result<Vec<u8>> {
        let base = payload(self.size);
        // SQLite's file doesn't show how it was filled, so take the fast way.
        let batch = if self.engine == Engine::Sqlite { 1024 } else { batch };
        let mut payloads = vec![base.clone(); batch];
        let mut q = open(self.engine, &self.file, false)?;
        let mut i = 0;
        while i < count {
            let n = batch.min(count - i);
            for p in &mut payloads[..n] {
                stamp(p, i as u64);
                i += 1;
            }
            if n == 1 {
                q.push(&payloads[0])?
            } else {
                q.push_batch(&payloads[..n])?
            }
            if i % 4096 == 0 && self.engine != Engine::Sqlite {
                q.sync()?;
            }
        }
        q.sync()?;
        Ok(base)
    }

    fn take(
        &self,
        batch: usize,
        mut step: impl FnMut(&mut dyn Handle, &mut dyn FnMut(&[u8])) -> Result<usize>,
    ) -> Result<Timing> {
        let base = self.prefill(self.ops, batch)?;
        let mut check = Check::new(&base, self.ops);
        let mut q = open(self.engine, &self.file, self.synced())?;
        let start = Instant::now();
        let mut left = self.ops;
        while left > 0 {
            match step(&mut *q, &mut |p| check.see(p))? {
                0 => break,
                n => left -= n,
            }
        }
        let elapsed = start.elapsed();
        check.done()?;
        check_that(q.is_empty()?, "the queue is empty")?;
        Ok(Timing::new(self.ops, elapsed))
    }

    fn roundtrip(&self) -> Result<Timing> {
        let base = payload(self.size);
        let mut p = base.clone();
        let mut check = Check::new(&base, self.ops);
        let mut samples = Vec::with_capacity(self.ops);
        let mut q = open(self.engine, &self.file, self.synced())?;
        let start = Instant::now();
        for i in 0..self.ops {
            stamp(&mut p, i as u64);
            let begin = Instant::now();
            q.push(&p)?;
            q.pop(&mut |p| check.see(p))?;
            samples.push(begin.elapsed().as_nanos() as u64);
        }
        let elapsed = start.elapsed();
        check.done()?;
        Ok(Timing { samples, ..Timing::new(self.ops, elapsed) })
    }

    /// Runs `work` on every thread, each with its own handle, until it returns.
    /// `work` has to count every finished operation in the counter it gets.
    ///
    /// The clock runs from when all threads are ready to when the first of them
    /// finds nothing left to do. What others still have under way by then is
    /// not counted, so a thread that is slow to notice the end costs nothing.
    fn on_threads<T: Send>(
        &self,
        work: impl Fn(usize, &mut dyn Handle, &AtomicUsize) -> Result<T> + Sync,
    ) -> Result<(Timing, Vec<T>)> {
        let opener = Opener::new(self.engine, &self.file, self.synced())?;
        let handles =
            (0..self.threads).map(|_| opener.handle()).collect::<Result<Vec<Box<dyn Handle>>>>()?;
        let barrier = Barrier::new(self.threads + 1);
        let finished = AtomicUsize::new(0);
        let end = OnceLock::new();
        std::thread::scope(|s| {
            let workers: Vec<_> = handles
                .into_iter()
                .enumerate()
                .map(|(t, mut q)| {
                    let (barrier, finished, end, work) = (&barrier, &finished, &end, &work);
                    s.spawn(move || {
                        barrier.wait();
                        let result = work(t, &mut *q, finished);
                        end.get_or_init(|| (Instant::now(), finished.load(Relaxed)));
                        result
                    })
                })
                .collect();
            let start = Instant::now();
            barrier.wait();
            let mut results = vec![];
            for w in workers {
                results.push(w.join().map_err(|_| "a thread panicked")??);
            }
            let (end, ops) = *end.get().ok_or("no threads")?;
            Ok((Timing::new(ops, end - start), results))
        })
    }

    fn push_threads(&self) -> Result<Timing> {
        let base = payload(self.size);
        let left = AtomicUsize::new(self.ops);
        let (timing, pushed) = self.on_threads(|t, q, finished| {
            let mut p = base.clone();
            let mut i = 0;
            while left.fetch_update(Relaxed, Relaxed, |n| n.checked_sub(1)).is_ok() {
                stamp(&mut p, ((t as u64) << 32) | i);
                q.push(&p)?;
                finished.fetch_add(1, Relaxed);
                i += 1;
            }
            Ok(i)
        })?;

        // The messages of one thread must be in its order.
        let mut next = vec![0; self.threads];
        let mut good = true;
        open(self.engine, &self.file, false)?.read_all(&mut |p| {
            let (t, i) = ((stamp_of(p) >> 32) as usize, stamp_of(p) & 0xffff_ffff);
            good &= next.get(t) == Some(&i) && p[8..] == base[8..];
            next[t.min(self.threads - 1)] += 1;
        })?;
        check_that(good && next == pushed, "all messages are there, in order")?;
        Ok(timing)
    }

    fn pop_threads(&self) -> Result<Timing> {
        let base = self.prefill(self.ops, 1)?;
        let (timing, seen) = self.on_threads(|_, q, finished| {
            let (mut count, mut sum, mut last, mut good) = (0u64, 0u64, None, true);
            while q.pop(&mut |p| {
                let i = stamp_of(p);
                good &= p.len() == base.len() && last < Some(i);
                last = Some(i);
                sum += i;
            })? > 0
            {
                finished.fetch_add(1, Relaxed);
                count += 1;
            }
            check_that(good, "messages come in order")?;
            Ok((count, sum))
        })?;
        let n = self.ops as u64;
        check_that(seen.iter().map(|s| s.0).sum::<u64>() == n, "every message came once")?;
        check_that(seen.iter().map(|s| s.1).sum::<u64>() == n * (n - 1) / 2, "the right ones")?;
        Ok(timing)
    }

    /// Opens a queue of `messages`, looks whether it is empty, and closes it.
    fn open(&self, messages: usize) -> Result<Timing> {
        self.prefill(messages, 1)?;
        let mut samples = Vec::with_capacity(self.ops);
        let start = Instant::now();
        for _ in 0..self.ops {
            let begin = Instant::now();
            let empty = open(self.engine, &self.file, true)?.is_empty()?;
            samples.push(begin.elapsed().as_nanos() as u64);
            check_that(!empty, "the queue has messages")?;
        }
        Ok(Timing { samples, ..Timing::new(self.ops, start.elapsed()) })
    }
}

fn check_that(ok: bool, what: &str) -> Result<()> {
    if ok { Ok(()) } else { Err(format!("check failed: {what}").into()) }
}

/// Random bytes, the same in every run.
fn payload(size: usize) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut out = Vec::with_capacity(size + 8);
    while out.len() < size {
        // xorshift64
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(size);
    out
}

/// Every message starts with its number, so that checks can tell them apart.
fn stamp(payload: &mut [u8], i: u64) {
    payload[..8].copy_from_slice(&i.to_le_bytes());
}

fn stamp_of(payload: &[u8]) -> u64 {
    payload.first_chunk().map_or(u64::MAX, |b| u64::from_le_bytes(*b))
}

/// Checks the number and length of each message, and all of the first and last.
/// Cheap enough to run inside the timed part.
struct Check<'a> {
    base: &'a [u8],
    want: usize,
    seen: usize,
    good: bool,
}

impl<'a> Check<'a> {
    fn new(base: &'a [u8], want: usize) -> Self {
        Check { base, want, seen: 0, good: true }
    }

    fn see(&mut self, p: &[u8]) {
        self.good &= p.len() == self.base.len() && stamp_of(p) == self.seen as u64;
        if self.seen == 0 || self.seen + 1 == self.want {
            self.good &= p[8..] == self.base[8..];
        }
        self.seen += 1;
    }

    fn done(&self) -> Result<()> {
        check_that(self.good, "payloads are right and in order")?;
        check_that(self.seen == self.want, "no message is missing")
    }
}
