use std::{fmt, io};

/// A `Result` whose error is [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// Everything that can go wrong with a queue.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The operating system reported an I/O error, such as a full disk.
    ///
    /// The queue stays usable. An operation that fails this way normally had no
    /// effect, but as with any commit, an error is not proof of that.
    Io(io::Error),
    /// A sync failed, so it is unknown which recent writes reached the disk.
    ///
    /// Kernels may drop the unwritten pages after reporting this once, so
    /// retrying the sync would lie. Every later operation on this handle
    /// returns the same error; reopen the queue to go on from what survived.
    SyncFailed,
    /// Stored data failed its checksum or makes no sense.
    Corrupt {
        /// What was being read.
        what: &'static str,
        /// Byte offset in the file.
        offset: u64,
    },
    /// The file exists and is not a pmqueue file.
    NotAQueue,
    /// The file was written by the Java version of pmqueue. See [`crate::legacy`].
    LegacyJavaFile,
    /// The file uses a format version this build does not know.
    UnsupportedVersion(u32),
    /// Another handle held the file lock for longer than the busy timeout.
    Busy,
    /// The queue has reached its configured maximum size.
    Full,
    /// The message or batch is larger than the format allows (just under 4 GiB).
    TooLarge,
    /// The lease ran out and the message was handed to someone else, or it was
    /// already acknowledged.
    LeaseLost,
    /// A thread panicked in the middle of an operation on this handle.
    Poisoned,
    /// An option has a value that cannot work.
    InvalidOption(&'static str),
}

impl Error {
    /// The same error, for somebody else who is affected.
    pub(crate) fn again(&self) -> Error {
        match self {
            Error::Io(e) => Error::Io(match e.raw_os_error() {
                Some(code) => io::Error::from_raw_os_error(code),
                None => io::Error::new(e.kind(), e.to_string()),
            }),
            Error::SyncFailed => Error::SyncFailed,
            &Error::Corrupt { what, offset } => Error::Corrupt { what, offset },
            Error::NotAQueue => Error::NotAQueue,
            Error::LegacyJavaFile => Error::LegacyJavaFile,
            &Error::UnsupportedVersion(v) => Error::UnsupportedVersion(v),
            Error::Busy => Error::Busy,
            Error::Full => Error::Full,
            Error::TooLarge => Error::TooLarge,
            Error::LeaseLost => Error::LeaseLost,
            Error::Poisoned => Error::Poisoned,
            &Error::InvalidOption(what) => Error::InvalidOption(what),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::SyncFailed => f.write_str("a sync failed; reopen the queue"),
            Error::Corrupt { what, offset } => write!(f, "corrupt {what} at byte {offset}"),
            Error::NotAQueue => f.write_str("not a pmqueue file"),
            Error::LegacyJavaFile => {
                f.write_str("this file was written by the Java version of pmqueue; import it first")
            }
            Error::UnsupportedVersion(v) => write!(f, "unsupported file format version {v}"),
            Error::Busy => f.write_str("the queue is locked by another handle"),
            Error::Full => f.write_str("the queue is at its maximum size"),
            Error::TooLarge => f.write_str("message or batch too large"),
            Error::LeaseLost => f.write_str("the lease on this message was lost"),
            Error::Poisoned => f.write_str("a thread panicked while using this queue"),
            Error::InvalidOption(what) => write!(f, "invalid option: {what}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}
