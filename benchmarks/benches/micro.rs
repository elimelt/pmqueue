//! CPU cost of the engine over a file in memory, without the kernel. See
//! README.md. Needs RUSTFLAGS="--cfg pmqueue_internals".

#[cfg(not(pmqueue_internals))]
fn main() {
    println!("Skipped. Run it with RUSTFLAGS=\"--cfg pmqueue_internals\".");
}

#[cfg(pmqueue_internals)]
fn main() {
    micro::run();
}

#[cfg(pmqueue_internals)]
mod micro {
    use std::hint::black_box;
    use std::time::{Duration, Instant};

    use criterion::{BatchSize, Bencher, BenchmarkId, Criterion, Throughput};
    use pmqueue::Durability::{Full, Os};
    use pmqueue::internals::bench::*;

    const BATCH: usize = 64;
    /// Messages that are handled in one go, between untimed fills or drains.
    const CHUNK: u64 = 1024;
    /// More than this means that space is not reused.
    const MAX_FILE: usize = 64 << 20;

    pub fn run() {
        let mut c = Criterion::default()
            .warm_up_time(Duration::from_millis(300))
            .measurement_time(Duration::from_millis(1000))
            .sample_size(30)
            .nresamples(10_000)
            .configure_from_args();
        codec(&mut c);
        for (mode, exclusive) in [("exclusive", true), ("shared", false)] {
            for size in [64, 1024] {
                queue(&mut c, mode, exclusive, size);
            }
        }
        sync_path(&mut c);
        two_handles(&mut c);
        recovery(&mut c);
        c.final_summary();
    }

    /// Bytes that don't repeat, the same in every run.
    fn payload(size: usize) -> Vec<u8> {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        (0..size)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    fn codec(c: &mut Criterion) {
        let mut g = c.benchmark_group("codec");
        let mut header = [0; HEADER_LEN];
        g.bench_function("header-encode", |b| {
            let mut id = 0;
            b.iter(|| {
                id += 1;
                encode_header(black_box(&mut header), id)
            });
        });
        encode_header(&mut header, 7);
        g.bench_function("header-decode", |b| {
            b.iter(|| decode_header(black_box(&header)).unwrap());
        });
        for size in [64, 1024] {
            let payloads = vec![payload(size); BATCH];
            g.throughput(Throughput::Bytes((BATCH * size) as u64));
            g.bench_function(BenchmarkId::new("batch-encode-64", size), |b| {
                b.iter(|| encode_batch(black_box(&payloads)).unwrap());
            });
        }
        for n in [1, 1000] {
            let ctl = encode_leases(n);
            g.throughput(Throughput::Elements(n));
            g.bench_function(BenchmarkId::new("read-leases", n), |b| {
                b.iter(|| read_leases(black_box(&ctl)).unwrap());
            });
        }
        g.finish();
    }

    /// Times `work`, which handles `batch` messages, in chunks with untimed work
    /// before and after each. `before` gets the number of calls to come.
    fn in_chunks<R>(
        b: &mut Bencher<'_>,
        batch: usize,
        before: impl Fn(u64),
        work: impl Fn() -> R,
        after: impl Fn(),
    ) {
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            let mut left = iters;
            while left > 0 {
                let n = left.min(CHUNK / batch as u64);
                before(n);
                let start = Instant::now();
                for _ in 0..n {
                    black_box(work());
                }
                elapsed += start.elapsed();
                after();
                left -= n;
            }
            elapsed
        });
    }

    fn drain(q: &MemQueue) {
        while !q.pop_batch(BATCH).unwrap().is_empty() {}
    }

    fn claim_and_ack(q: &MemQueue, max: usize) {
        let found = q.claim_batch(max).unwrap();
        let receipts: Vec<_> = found.iter().map(|(_, r)| *r).collect();
        assert_eq!(q.ack(&receipts).unwrap(), max);
    }

    fn queue(c: &mut Criterion, mode: &str, exclusive: bool, size: usize) {
        let file = MemFile::default();
        let q = MemQueue::open(&file, exclusive, Os).unwrap();
        let one = payload(size);
        let many = vec![one.clone(); BATCH];
        let push = || q.push(&one).unwrap();
        let push_64 = || q.push_batch(&many).unwrap();
        // One frame per message, or per 64.
        let singles = |n| (0..n).for_each(|_| _ = push());
        let batches = |n| (0..n).for_each(|_| _ = push_64());

        let mut g = c.benchmark_group(mode);
        g.throughput(Throughput::Elements(1));
        g.bench_function(BenchmarkId::new("push", size), |b| {
            in_chunks(b, 1, |_| (), push, || drain(&q));
        });
        g.bench_function(BenchmarkId::new("pop", size), |b| {
            in_chunks(b, 1, singles, || q.pop().unwrap().unwrap(), || drain(&q));
        });
        g.bench_function(BenchmarkId::new("claim-ack", size), |b| {
            in_chunks(b, 1, singles, || claim_and_ack(&q, 1), || drain(&q));
        });
        g.bench_function(BenchmarkId::new("push-pop", size), |b| {
            b.iter(|| {
                push();
                q.pop().unwrap().unwrap()
            });
        });

        g.throughput(Throughput::Elements(BATCH as u64));
        g.bench_function(BenchmarkId::new("push-64", size), |b| {
            in_chunks(b, BATCH, |_| (), push_64, || drain(&q));
        });
        g.bench_function(BenchmarkId::new("pop-64", size), |b| {
            let pop = || {
                let found = q.pop_batch(BATCH).unwrap();
                assert_eq!(found.len(), BATCH);
                found
            };
            in_chunks(b, BATCH, batches, pop, || drain(&q));
        });
        g.bench_function(BenchmarkId::new("claim-ack-64", size), |b| {
            in_chunks(b, BATCH, batches, || claim_and_ack(&q, BATCH), || drain(&q));
        });
        g.finish();
        assert!(q.is_empty().unwrap());
        assert!(file.size() < MAX_FILE, "space is not reused: {} bytes", file.size());
    }

    /// Like `push-pop`, plus what `Durability::Full` does around the sync.
    fn sync_path(c: &mut Criterion) {
        let mut g = c.benchmark_group("synced");
        let one = payload(64);
        for (mode, exclusive) in [("exclusive", true), ("shared", false)] {
            let q = MemQueue::open(&MemFile::default(), exclusive, Full).unwrap();
            g.bench_function(BenchmarkId::new("push-pop", mode), |b| {
                b.iter(|| {
                    q.push(&one).unwrap();
                    q.pop().unwrap().unwrap()
                });
            });
        }
        g.finish();
    }

    fn two_handles(c: &mut Criterion) {
        const FRAMES: u64 = 1000;
        let file = MemFile::default();
        let a = MemQueue::open(&file, false, Os).unwrap();
        let other = MemQueue::open(&file, false, Os).unwrap();
        let one = payload(64);

        let mut g = c.benchmark_group("two-handles");
        g.bench_function("push-pop", |b| {
            b.iter(|| {
                a.push(&one).unwrap();
                other.pop().unwrap().unwrap()
            });
        });
        g.throughput(Throughput::Elements(FRAMES));
        g.bench_function("catch-up-1000", |b| {
            b.iter_custom(|iters| {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iters {
                    (0..FRAMES).for_each(|_| _ = a.push(&one).unwrap());
                    let start = Instant::now();
                    let len = other.len().unwrap();
                    elapsed += start.elapsed();
                    assert_eq!(len, FRAMES);
                    drain(&a);
                    other.len().unwrap();
                }
                elapsed
            });
        });
        g.finish();
        assert!(file.size() < MAX_FILE);
    }

    fn recovery(c: &mut Criterion) {
        const MESSAGES: usize = 10_000;
        let one = payload(64);
        let messages = MemFile::default();
        let q = MemQueue::open(&messages, false, Full).unwrap();
        (0..MESSAGES).for_each(|_| _ = q.push(&one).unwrap());
        let leases = messages.copy();
        let q = MemQueue::open(&leases, false, Full).unwrap();
        while !q.claim_batch(BATCH).unwrap().is_empty() {}

        let mut g = c.benchmark_group("open");
        g.sample_size(20);
        for (name, file) in [("10k-messages", &messages), ("10k-leases", &leases)] {
            g.bench_function(name, |b| {
                b.iter_batched(
                    || file.copy(),
                    |f| MemQueue::open(&f, false, Full).unwrap(),
                    BatchSize::PerIteration,
                );
            });
        }
        g.finish();
    }
}
