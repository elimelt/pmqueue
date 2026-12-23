use std::fmt;
use std::ops::Deref;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// A message to put in a queue: bytes, and a number that is yours to use.
///
/// Anything that looks like bytes converts into one, so `queue.push("hello")`
/// works. Use this type to set the kind:
///
/// ```
/// # let dir = tempfile::tempdir()?;
/// # let queue = pmqueue::Queue::open(dir.path().join("q.pmq"))?;
/// use pmqueue::NewMessage;
/// queue.push(NewMessage::new(b"resize 42.png").kind(7))?;
/// assert_eq!(queue.pop()?.unwrap().kind(), 7);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewMessage<'a> {
    pub(crate) payload: &'a [u8],
    pub(crate) kind: u32,
}

impl<'a> NewMessage<'a> {
    /// A message of kind 0.
    pub fn new(payload: &'a [u8]) -> Self {
        NewMessage { payload, kind: 0 }
    }

    /// Sets the kind. pmqueue stores it and gives it back, nothing more.
    pub fn kind(self, kind: u32) -> Self {
        NewMessage { kind, ..self }
    }
}

impl<'a, T: AsRef<[u8]> + ?Sized> From<&'a T> for NewMessage<'a> {
    fn from(payload: &'a T) -> Self {
        NewMessage::new(payload.as_ref())
    }
}

/// A message taken from a queue. Dereferences to its payload.
///
/// The payload is not copied out of the read buffer, so a message keeps up to
/// a few hundred KiB (or its whole batch, if that is larger) alive with it. Use
/// [`to_vec`](slice::to_vec) on it to hold on to many messages for long.
#[derive(Clone)]
pub struct Message {
    pub(crate) id: u64,
    pub(crate) kind: u32,
    pub(crate) time_ms: u64,
    pub(crate) attempts: u32,
    pub(crate) buf: Arc<Vec<u8>>,
    pub(crate) start: usize,
    pub(crate) end: usize,
}

impl Message {
    /// Position in the queue's history. Starts at 1 and goes up by one per
    /// message. If power loss undoes a push that wasn't synced, the next push
    /// gets the same id.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// The kind given to [`NewMessage::kind`], or 0.
    pub fn kind(&self) -> u32 {
        self.kind
    }

    /// When the message was pushed, by the wall clock, in whole milliseconds.
    pub fn pushed_at(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_millis(self.time_ms)
    }

    /// How often the message has been delivered, this time included. More than
    /// 1 means that an earlier consumer released it, lost its lease or crashed.
    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    /// The payload.
    pub fn payload(&self) -> &[u8] {
        &self.buf[self.start..self.end]
    }
}

impl Deref for Message {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.payload()
    }
}

impl AsRef<[u8]> for Message {
    fn as_ref(&self) -> &[u8] {
        self.payload()
    }
}

impl fmt::Debug for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Message")
            .field("id", &self.id)
            .field("kind", &self.kind)
            .field("attempts", &self.attempts)
            .field("payload_len", &self.len())
            .finish_non_exhaustive()
    }
}
