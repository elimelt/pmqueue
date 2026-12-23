//! The queues under test behind one small trait. Every engine does what a
//! careful user of it would write, and nothing more.

use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pmqueue::{Delivery, Durability, NewMessage, Options};
use queue_file::QueueFile;
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};

pub type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const LEASE: Duration = Duration::from_secs(30);

/// One thread's access to a queue. Payloads go to `f` in order.
pub trait Handle: Send {
    /// Adds one message in a commit of its own.
    fn push(&mut self, payload: &[u8]) -> Result<()>;
    /// Adds all messages in one commit.
    fn push_batch(&mut self, payloads: &[Vec<u8>]) -> Result<()>;
    /// Removes one message in a commit of its own. Returns how many it got.
    fn pop(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<usize>;
    /// Removes up to `max` messages in one commit.
    fn pop_batch(&mut self, max: usize, f: &mut dyn FnMut(&[u8])) -> Result<usize>;
    /// Borrows up to `max` messages, then acknowledges them.
    fn claim_ack(&mut self, _max: usize, _f: &mut dyn FnMut(&[u8])) -> Result<usize> {
        Err("this engine has no claim".into())
    }
    /// Passes every message to `f`, for checks. May use the queue up.
    fn read_all(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<()>;
    fn is_empty(&mut self) -> Result<bool>;
    /// Puts everything on disk.
    fn sync(&mut self) -> Result<()>;
}

/// One worker's access to a queue whose messages are borrowed, dealt with and
/// then acknowledged.
pub trait Jobs: Send {
    /// Adds one message in a commit of its own.
    fn push(&mut self, payload: &[u8]) -> Result<()>;
    /// Adds all messages in one commit.
    fn push_batch(&mut self, payloads: &[Vec<u8>]) -> Result<()>;
    /// Borrows the message at the front, and waits up to `timeout` for one.
    fn claim(&mut self, timeout: Duration, f: &mut dyn FnMut(&[u8])) -> Result<Option<Ticket>>;
    /// Removes a borrowed message for good.
    fn ack(&mut self, ticket: Ticket) -> Result<()>;
    /// Passes every message to `f`, for checks. May use the queue up.
    fn read_all(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<()>;
    /// Puts everything on disk.
    fn sync(&mut self) -> Result<()>;
}

/// What a worker needs to acknowledge a message.
pub enum Ticket {
    Pmqueue(Delivery),
    Sqlite { id: i64, attempts: i64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    Pmqueue,
    PmqueueExcl,
    Sqlite,
    QueueFile,
}

impl Engine {
    pub fn parse(name: &str) -> Result<Self> {
        Ok(match name {
            "pmqueue" => Engine::Pmqueue,
            "pmqueue-excl" => Engine::PmqueueExcl,
            "sqlite" => Engine::Sqlite,
            "queue-file" => Engine::QueueFile,
            _ => return Err(format!("unknown engine {name}").into()),
        })
    }
}

/// An open queue that can give every thread a handle.
pub struct Opener {
    path: PathBuf,
    synced: bool,
    shared: Option<pmqueue::Queue>,
    engine: Engine,
    bell: Arc<Bell>,
}

impl Opener {
    /// `synced` says whether every commit has to be on disk before it returns.
    pub fn new(engine: Engine, path: &Path, synced: bool) -> Result<Self> {
        let level = if synced { Durability::Full } else { Durability::Os };
        let shared = match engine {
            Engine::Pmqueue | Engine::PmqueueExcl => Some(
                Options::new()
                    .durability(level)
                    .ack_durability(level)
                    .exclusive(engine == Engine::PmqueueExcl)
                    .open(path)?,
            ),
            _ => None,
        };
        Ok(Opener { path: path.to_owned(), synced, shared, engine, bell: Arc::default() })
    }

    pub fn handle(&self) -> Result<Box<dyn Handle>> {
        Ok(match (&self.shared, self.engine) {
            (Some(q), _) => Box::new(q.clone()),
            (None, Engine::Sqlite) => Box::new(Sqlite::open(&self.path, self.synced)?),
            (None, _) => Box::new(Tape::open(&self.path, self.synced)?),
        })
    }

    pub fn jobs(&self) -> Result<Box<dyn Jobs>> {
        Ok(match (&self.shared, self.engine) {
            (Some(q), _) => Box::new(q.clone()),
            (None, Engine::Sqlite) => {
                Box::new(SqliteJobs::open(&self.path, self.synced, self.bell.clone())?)
            }
            (None, _) => return Err("this engine has no claim".into()),
        })
    }
}

/// A queue with a single handle.
pub fn open(engine: Engine, path: &Path, synced: bool) -> Result<Box<dyn Handle>> {
    Opener::new(engine, path, synced)?.handle()
}

// ---- pmqueue ----

impl Handle for pmqueue::Queue {
    fn push(&mut self, payload: &[u8]) -> Result<()> {
        pmqueue::Queue::push(self, NewMessage::new(payload).kind(1))?;
        Ok(())
    }

    fn push_batch(&mut self, payloads: &[Vec<u8>]) -> Result<()> {
        pmqueue::Queue::push_batch(self, payloads.iter().map(|p| NewMessage::new(p).kind(1)))?;
        Ok(())
    }

    fn pop(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<usize> {
        let message = pmqueue::Queue::pop(self)?;
        Ok(message.map_or(0, |m| {
            f(&m);
            1
        }))
    }

    fn pop_batch(&mut self, max: usize, f: &mut dyn FnMut(&[u8])) -> Result<usize> {
        let messages = pmqueue::Queue::pop_batch(self, max)?;
        messages.iter().for_each(|m| f(m));
        Ok(messages.len())
    }

    fn claim_ack(&mut self, max: usize, f: &mut dyn FnMut(&[u8])) -> Result<usize> {
        if max == 1 {
            let Some(delivery) = pmqueue::Queue::claim(self, LEASE)? else { return Ok(0) };
            f(&delivery);
            delivery.ack()?;
            return Ok(1);
        }
        let deliveries = self.claim_batch(max, LEASE)?;
        deliveries.iter().for_each(|d| f(d));
        let claimed = deliveries.len();
        if self.ack_batch(&deliveries)? != claimed {
            return Err("lost a lease".into());
        }
        Ok(claimed)
    }

    fn read_all(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<()> {
        while Handle::pop_batch(self, 256, f)? > 0 {}
        Ok(())
    }

    fn is_empty(&mut self) -> Result<bool> {
        Ok(pmqueue::Queue::is_empty(self)?)
    }

    fn sync(&mut self) -> Result<()> {
        Ok(pmqueue::Queue::sync(self)?)
    }
}

impl Jobs for pmqueue::Queue {
    fn push(&mut self, payload: &[u8]) -> Result<()> {
        Handle::push(self, payload)
    }

    fn push_batch(&mut self, payloads: &[Vec<u8>]) -> Result<()> {
        Handle::push_batch(self, payloads)
    }

    fn claim(&mut self, timeout: Duration, f: &mut dyn FnMut(&[u8])) -> Result<Option<Ticket>> {
        let delivery = self.claim_timeout(LEASE, timeout)?;
        Ok(delivery.map(|d| {
            f(&d);
            Ticket::Pmqueue(d)
        }))
    }

    fn ack(&mut self, ticket: Ticket) -> Result<()> {
        let Ticket::Pmqueue(delivery) = ticket else { return Err("not my ticket".into()) };
        Ok(delivery.ack()?)
    }

    fn read_all(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<()> {
        Handle::read_all(self, f)
    }

    fn sync(&mut self) -> Result<()> {
        Handle::sync(self)
    }
}

// ---- SQLite ----

struct Sqlite {
    db: Connection,
}

const INSERT: &str = "INSERT INTO q (kind, ts, payload) VALUES (?1, ?2, ?3)";
const POP: &str =
    "DELETE FROM q WHERE id = (SELECT min(id) FROM q) RETURNING id, kind, ts, payload";
const FRONT: &str = "SELECT id, kind, ts, payload FROM q ORDER BY id LIMIT ?1";
const REMOVE_TO: &str = "DELETE FROM q WHERE id <= ?1";

fn connect(path: &Path, synced: bool) -> Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::default())?;
    db.busy_timeout(Duration::from_secs(60))?;
    db.pragma_update(None, "journal_mode", "wal")?;
    db.pragma_update(None, "synchronous", if synced { "full" } else { "off" })?;
    Ok(db)
}

/// Moves everything from the log to the database, and syncs that.
fn checkpoint(db: &Connection) -> Result<()> {
    db.pragma_update(None, "synchronous", "full")?;
    let busy: i64 = db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
    if busy != 0 { Err("checkpoint did not finish".into()) } else { Ok(()) }
}

fn insert_all(db: &mut Connection, insert: &str, payloads: &[Vec<u8>]) -> Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    {
        let mut insert = tx.prepare_cached(insert)?;
        let now = now_ms();
        for payload in payloads {
            insert.execute(params![1, now, payload])?;
        }
    }
    Ok(tx.commit()?)
}

impl Sqlite {
    fn open(path: &Path, synced: bool) -> Result<Self> {
        let db = connect(path, synced)?;
        db.execute(
            "CREATE TABLE IF NOT EXISTS q (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind INTEGER NOT NULL,
                ts INTEGER NOT NULL,
                payload BLOB NOT NULL
            )",
            [],
        )?;
        Ok(Sqlite { db })
    }
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

/// Hands over the payload without a copy, and returns the id.
fn take_row(row: &rusqlite::Row<'_>, f: &mut dyn FnMut(&[u8])) -> Result<i64> {
    let (id, _kind, _ts): (i64, u32, i64) = (row.get(0)?, row.get(1)?, row.get(2)?);
    f(row.get_ref(3)?.as_blob()?);
    Ok(id)
}

impl Handle for Sqlite {
    fn push(&mut self, payload: &[u8]) -> Result<()> {
        self.db.prepare_cached(INSERT)?.execute(params![1, now_ms(), payload])?;
        Ok(())
    }

    fn push_batch(&mut self, payloads: &[Vec<u8>]) -> Result<()> {
        insert_all(&mut self.db, INSERT, payloads)
    }

    fn pop(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<usize> {
        let mut pop = self.db.prepare_cached(POP)?;
        let mut rows = pop.query([])?;
        let mut n = 0;
        // Stepping to the end is what commits.
        while let Some(row) = rows.next()? {
            take_row(row, f)?;
            n += 1;
        }
        Ok(n)
    }

    fn pop_batch(&mut self, max: usize, f: &mut dyn FnMut(&[u8])) -> Result<usize> {
        let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut n = 0;
        {
            let mut front = tx.prepare_cached(FRONT)?;
            let mut rows = front.query([max as i64])?;
            let mut last = None;
            while let Some(row) = rows.next()? {
                last = Some(take_row(row, f)?);
                n += 1;
            }
            drop(rows);
            if let Some(last) = last {
                tx.prepare_cached(REMOVE_TO)?.execute([last])?;
            }
        }
        tx.commit()?;
        Ok(n)
    }

    fn read_all(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<()> {
        let mut all = self.db.prepare_cached(FRONT)?;
        let mut rows = all.query([-1])?;
        while let Some(row) = rows.next()? {
            take_row(row, f)?;
        }
        Ok(())
    }

    fn is_empty(&mut self) -> Result<bool> {
        Ok(!self.db.prepare_cached("SELECT 1 FROM q LIMIT 1")?.exists([])?)
    }

    fn sync(&mut self) -> Result<()> {
        checkpoint(&self.db)
    }
}

/// A table of jobs. `due` is 0 until a job is claimed, then the end of its
/// lease. Only claimed jobs are in the index, so a push doesn't pay for it.
struct SqliteJobs {
    db: Connection,
    synced: bool,
    /// Whether the connection syncs its commits right now.
    syncing: bool,
    bell: Arc<Bell>,
}

const JOBS: &str = "
    CREATE TABLE IF NOT EXISTS jobs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        kind INTEGER NOT NULL,
        ts INTEGER NOT NULL,
        due INTEGER NOT NULL DEFAULT 0,
        attempts INTEGER NOT NULL DEFAULT 0,
        payload BLOB NOT NULL
    );
    CREATE INDEX IF NOT EXISTS jobs_due ON jobs (due) WHERE due > 0;";
const JOBS_INSERT: &str = "INSERT INTO jobs (kind, ts, payload) VALUES (?1, ?2, ?3)";
/// Jobs whose lease ran out go first, as in pmqueue.
const JOBS_CLAIM: &str = "
    UPDATE jobs SET due = ?1 + ?2, attempts = attempts + 1
    WHERE id = coalesce(
        (SELECT id FROM jobs WHERE due > 0 AND due <= ?1 ORDER BY due LIMIT 1),
        (SELECT id FROM jobs WHERE due = 0 ORDER BY id LIMIT 1))
    RETURNING id, attempts, kind, ts, payload";
const JOBS_ACK: &str = "DELETE FROM jobs WHERE id = ?1 AND attempts = ?2";

impl SqliteJobs {
    fn open(path: &Path, synced: bool, bell: Arc<Bell>) -> Result<Self> {
        let db = connect(path, synced)?;
        db.execute_batch(JOBS)?;
        Ok(SqliteJobs { db, synced, syncing: synced, bell })
    }

    /// With `synchronous=NORMAL` a commit isn't synced, but the next one with
    /// `FULL` makes it durable too.
    fn set_syncing(&mut self, on: bool) -> Result<()> {
        if self.synced && self.syncing != on {
            self.db.pragma_update(None, "synchronous", if on { "full" } else { "normal" })?;
            self.syncing = on;
        }
        Ok(())
    }

    fn try_claim(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<Option<Ticket>> {
        let mut claim = self.db.prepare_cached(JOBS_CLAIM)?;
        let mut rows = claim.query(params![now_ms(), LEASE.as_millis() as i64])?;
        let mut ticket = None;
        while let Some(row) = rows.next()? {
            let (_kind, _ts): (u32, i64) = (row.get(2)?, row.get(3)?);
            f(row.get_ref(4)?.as_blob()?);
            ticket = Some(Ticket::Sqlite { id: row.get(0)?, attempts: row.get(1)? });
        }
        Ok(ticket)
    }
}

impl Jobs for SqliteJobs {
    fn push(&mut self, payload: &[u8]) -> Result<()> {
        self.set_syncing(true)?;
        self.db.prepare_cached(JOBS_INSERT)?.execute(params![1, now_ms(), payload])?;
        self.bell.ring();
        Ok(())
    }

    fn push_batch(&mut self, payloads: &[Vec<u8>]) -> Result<()> {
        self.set_syncing(true)?;
        insert_all(&mut self.db, JOBS_INSERT, payloads)?;
        self.bell.ring();
        Ok(())
    }

    fn claim(&mut self, timeout: Duration, f: &mut dyn FnMut(&[u8])) -> Result<Option<Ticket>> {
        // Losing a claim only means that the job is done again.
        self.set_syncing(false)?;
        let deadline = Instant::now() + timeout;
        let mut nap = Duration::from_micros(500);
        loop {
            let heard = self.bell.rings();
            if let Some(ticket) = self.try_claim(f)? {
                return Ok(Some(ticket));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            self.bell.wait(heard, nap);
            nap = (nap * 2).min(Duration::from_millis(10));
        }
    }

    fn ack(&mut self, ticket: Ticket) -> Result<()> {
        let Ticket::Sqlite { id, attempts } = ticket else { return Err("not my ticket".into()) };
        self.set_syncing(true)?;
        match self.db.prepare_cached(JOBS_ACK)?.execute([id, attempts])? {
            1 => Ok(()),
            _ => Err("lost a lease".into()),
        }
    }

    fn read_all(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<()> {
        let mut all = self.db.prepare_cached("SELECT payload FROM jobs ORDER BY id")?;
        let mut rows = all.query([])?;
        while let Some(row) = rows.next()? {
            f(row.get_ref(0)?.as_blob()?);
        }
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        checkpoint(&self.db)
    }
}

/// Wakes the threads of this process that wait for a job. Other processes look
/// again now and then, at the same intervals as pmqueue.
#[derive(Default)]
struct Bell {
    rings: Mutex<u64>,
    rung: Condvar,
}

impl Bell {
    fn ring(&self) {
        *self.rings.lock().unwrap() += 1;
        self.rung.notify_all();
    }

    fn rings(&self) -> u64 {
        *self.rings.lock().unwrap()
    }

    /// Waits until it has rung more often than `heard`.
    fn wait(&self, heard: u64, timeout: Duration) {
        let rings = self.rings.lock().unwrap();
        drop(self.rung.wait_timeout_while(rings, timeout, |n| *n == heard).unwrap());
    }
}

// ---- queue-file ----

struct Tape {
    file: QueueFile,
    buf: Vec<u8>,
}

impl Tape {
    fn open(path: &Path, synced: bool) -> Result<Self> {
        let mut file = QueueFile::open(path)?;
        file.set_sync_writes(synced);
        // The default is to overwrite removed messages with zeros. Nobody else
        // here does that, so don't make it pay for it.
        file.set_overwrite_on_remove(false);
        Ok(Tape { file, buf: Vec::new() })
    }
}

impl Handle for Tape {
    fn push(&mut self, payload: &[u8]) -> Result<()> {
        Ok(self.file.add(payload)?)
    }

    fn push_batch(&mut self, payloads: &[Vec<u8>]) -> Result<()> {
        Ok(self.file.add_n(payloads)?)
    }

    fn pop(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<usize> {
        if !self.file.peek_into(&mut self.buf)? {
            return Ok(0);
        }
        self.file.remove()?;
        f(&self.buf);
        Ok(1)
    }

    fn pop_batch(&mut self, max: usize, f: &mut dyn FnMut(&[u8])) -> Result<usize> {
        let mut n = 0;
        for payload in self.file.iter().take(max) {
            f(&payload);
            n += 1;
        }
        self.file.remove_n(n)?;
        Ok(n)
    }

    fn read_all(&mut self, f: &mut dyn FnMut(&[u8])) -> Result<()> {
        self.file.iter().for_each(|payload| f(&payload));
        Ok(())
    }

    fn is_empty(&mut self) -> Result<bool> {
        Ok(self.file.is_empty())
    }

    fn sync(&mut self) -> Result<()> {
        Ok(self.file.sync_all()?)
    }
}
