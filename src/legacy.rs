//! Reading files written by the Java version of pmqueue.
//!
//! The old format has a 24-byte big-endian header (front offset, rear offset,
//! reserved) and then one block per message: size and CRC-32, both big-endian,
//! and the serialized message in the byte order of the machine that wrote it.
//! Every machine that Java 21 commonly runs on is little-endian, and that is
//! what this module reads.

use std::fs::File;
use std::path::Path;

use crate::engine::Batch;
use crate::error::{Error, Result};
use crate::queue::Queue;
use crate::storage::Storage;

const QUEUE_HEADER_LEN: u64 = 24;
const BLOCK_HEADER_LEN: u64 = 8;
const MESSAGE_HEADER_LEN: usize = 16;

fn be64(b: &[u8]) -> u64 {
    u64::from_be_bytes(b[..8].try_into().unwrap())
}

/// Whether these first bytes of a file could be a Java queue header.
pub(crate) fn is_header(head: &[u8], file_len: u64) -> bool {
    head.len() >= QUEUE_HEADER_LEN as usize && {
        let (front, rear) = (be64(head), be64(&head[8..]));
        QUEUE_HEADER_LEN <= front && front <= rear && rear <= file_len
    }
}

/// Copies every message still waiting in the Java queue file at `path` to the
/// end of `queue`, with its data, type and timestamp. Returns how many.
///
/// The message type becomes the [kind](crate::Message::kind), as the same 32
/// bits. The old file is only read. If this fails, for example with
/// [`Error::Corrupt`] on a damaged block, the messages before that point have
/// been copied, so import into a new file and start over if it happens.
///
/// Make sure that no Java process has the file open: the Java version does not
/// lock it, and keeps up to 64 accepted messages in memory only.
pub fn import(path: impl AsRef<Path>, queue: &Queue) -> Result<u64> {
    let file = File::open(path)?;
    let len = Storage::len(&file)?;
    let mut head = [0; QUEUE_HEADER_LEN as usize];
    let n = file.read_at(&mut head, 0)?;
    if !is_header(&head[..n], len) {
        return Err(Error::NotAQueue);
    }
    let (mut at, rear) = (be64(&head), be64(&head[8..]));
    let mut imported = 0;
    let mut pending: Vec<Vec<u8>> = Vec::new();
    let mut pending_len = 0;
    loop {
        let block = if at < rear { read_block(&file, at, rear) } else { Ok(None) };
        if let Ok(Some(data)) = block {
            at += BLOCK_HEADER_LEN + data.len() as u64;
            pending_len += data.len();
            pending.push(data);
            if pending_len < 1 << 20 {
                continue;
            }
            pending_len = 0;
            imported += flush(&mut pending, queue)?;
        } else {
            imported += flush(&mut pending, queue)?;
            return block.map(|_| imported);
        }
    }
}

/// Reads and checks the serialized message in the block at `at`.
fn read_block(file: &File, at: u64, rear: u64) -> Result<Option<Vec<u8>>> {
    let corrupt = Error::Corrupt { what: "Java message block", offset: at };
    let mut block = [0; BLOCK_HEADER_LEN as usize];
    let n = file.read_at(&mut block, at)?;
    let size = u32::from_be_bytes(block[..4].try_into().unwrap());
    let crc = u32::from_be_bytes(block[4..].try_into().unwrap());
    let end = at + BLOCK_HEADER_LEN + u64::from(size);
    if n < block.len() || end > rear || (size as usize) < MESSAGE_HEADER_LEN {
        return Err(corrupt);
    }
    let mut data = vec![0; size as usize];
    file.read_at(&mut data, at + BLOCK_HEADER_LEN)?;
    let data_len = u32::from_le_bytes(data[12..16].try_into().unwrap()) as usize;
    // With checksums turned off, the Java version stored 0.
    let intact = crc == 0 || crc == crc32fast::hash(&data);
    if intact && data_len == data.len() - MESSAGE_HEADER_LEN {
        Ok(Some(data))
    } else {
        Err(corrupt)
    }
}

fn flush(pending: &mut Vec<Vec<u8>>, queue: &Queue) -> Result<u64> {
    let messages = pending.iter().map(|d| {
        let time_ms = u64::from_le_bytes(d[..8].try_into().unwrap());
        let kind = u32::from_le_bytes(d[8..12].try_into().unwrap());
        (kind, time_ms, &d[MESSAGE_HEADER_LEN..])
    });
    queue.push_encoded(Batch::encode(messages, true)?)?;
    let n = pending.len() as u64;
    pending.clear();
    Ok(n)
}
