//! The queues under test behind one small trait. Every engine does what a
//! careful user of it would write, and nothing more.

use std::error::Error;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pmqueue::{Durability, NewMessage, Options};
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
        Ok(Opener { path: path.to_owned(), synced, shared, engine })
    }

    pub fn handle(&self) -> Result<Box<dyn Handle>> {
        Ok(match (&self.shared, self.engine) {
            (Some(q), _) => Box::new(q.clone()),
            (None, Engine::Sqlite) => Box::new(Sqlite::open(&self.path, self.synced)?),
            (None, _) => Box::new(Tape::open(&self.path, self.synced)?),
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
            let Some(delivery) = self.claim(LEASE)? else { return Ok(0) };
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

// ---- SQLite ----

struct Sqlite {
    db: Connection,
}

const INSERT: &str = "INSERT INTO q (kind, ts, payload) VALUES (?1, ?2, ?3)";
const POP: &str =
    "DELETE FROM q WHERE id = (SELECT min(id) FROM q) RETURNING id, kind, ts, payload";
const FRONT: &str = "SELECT id, kind, ts, payload FROM q ORDER BY id LIMIT ?1";
const REMOVE_TO: &str = "DELETE FROM q WHERE id <= ?1";

impl Sqlite {
    fn open(path: &Path, synced: bool) -> Result<Self> {
        let db = Connection::open_with_flags(path, OpenFlags::default())?;
        db.busy_timeout(Duration::from_secs(60))?;
        db.pragma_update(None, "journal_mode", "wal")?;
        db.pragma_update(None, "synchronous", if synced { "full" } else { "off" })?;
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
        let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut insert = tx.prepare_cached(INSERT)?;
            let now = now_ms();
            for payload in payloads {
                insert.execute(params![1, now, payload])?;
            }
        }
        Ok(tx.commit()?)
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
        // Move everything from the log to the database, and sync that.
        self.db.pragma_update(None, "synchronous", "full")?;
        let busy: i64 = self.db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        if busy != 0 { Err("checkpoint did not finish".into()) } else { Ok(()) }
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
