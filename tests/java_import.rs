//! Importing queue files of the Java version.

mod common;

use std::path::Path;
use std::time::{Duration, SystemTime};

use common::{Temp, drain, fast, text};
use pmqueue::{Error, Message, NewMessage, Queue, legacy};

/// Builds a Java queue file byte by byte.
struct JavaFile {
    front: u64,
    bytes: Vec<u8>,
}

const TIME: u64 = 1_700_000_000_123;

impl JavaFile {
    fn new() -> JavaFile {
        JavaFile { front: 24, bytes: vec![0; 24] }
    }

    fn message(self, kind: i32, time_ms: u64, data: &[u8]) -> JavaFile {
        let mut body = time_ms.to_le_bytes().to_vec();
        body.extend(kind.to_le_bytes());
        body.extend((data.len() as u32).to_le_bytes());
        body.extend(data);
        let crc = crc32(&body);
        self.block(crc, &body)
    }

    fn block(mut self, crc: u32, body: &[u8]) -> JavaFile {
        self.bytes.extend((body.len() as u32).to_be_bytes());
        self.bytes.extend(crc.to_be_bytes());
        self.bytes.extend(body);
        self
    }

    /// Everything so far has been polled.
    fn polled(mut self) -> JavaFile {
        self.front = self.bytes.len() as u64;
        self
    }

    /// The finished file, with `extra` bytes at the end like those the Java
    /// version allocates in advance.
    fn finish(mut self, extra: usize) -> Vec<u8> {
        let rear = self.bytes.len() as u64;
        self.bytes[..8].copy_from_slice(&self.front.to_be_bytes());
        self.bytes[8..16].copy_from_slice(&rear.to_be_bytes());
        self.bytes.extend(vec![0; extra]);
        self.bytes
    }
}

/// CRC-32 as in zip files, one bit at a time.
fn crc32(data: &[u8]) -> u32 {
    !data.iter().fold(!0, |crc, &b| {
        (0..8).fold(crc ^ u32::from(b), |c, _| (c >> 1) ^ (0xEDB8_8320 & (c & 1).wrapping_neg()))
    })
}

/// Writes the file, imports it into a new queue, and checks that it is only read.
fn import(temp: &Temp, content: &[u8]) -> (pmqueue::Result<u64>, Queue) {
    let path = temp.file("java.dat");
    std::fs::write(&path, content).unwrap();
    let queue = fast().open(temp.path()).unwrap();
    let result = legacy::import(&path, &queue);
    assert!(std::fs::read(&path).unwrap() == content, "import changed the file");
    (result, queue)
}

fn time_ms(m: &Message) -> u64 {
    m.pushed_at().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() as u64
}

#[test]
fn data_type_and_timestamp_are_kept() {
    let temp = Temp::new();
    let all_bytes: Vec<u8> = (0..=255).collect();
    let sent: [(i32, u64, &[u8]); 5] = [
        (1, TIME, b"first"),
        (-1, TIME + 1, b""),
        (i32::MIN, 0, &all_bytes),
        (i32::MAX, TIME - 5, &[0; 5000]),
        (0, TIME, b"last"),
    ];
    let file =
        sent.iter().fold(JavaFile::new(), |f, &(kind, time, data)| f.message(kind, time, data));
    let (result, queue) = import(&temp, &file.finish(1 << 20));
    assert_eq!(result.unwrap(), 5);
    let messages = queue.pop_batch(9).unwrap();
    let got: Vec<_> = messages.iter().map(|m| (m.kind() as i32, time_ms(m), m.payload())).collect();
    assert_eq!(got, sent);
}

#[test]
fn imported_messages_go_behind_those_already_there() {
    let temp = Temp::new();
    fast().open(temp.path()).unwrap().push("old").unwrap();
    let file = JavaFile::new().message(1, TIME, b"java").finish(0);
    let (result, queue) = import(&temp, &file);
    assert_eq!(result.unwrap(), 1);
    queue.push("new").unwrap();
    drop(queue);
    assert_eq!(drain(&fast().open(temp.path()).unwrap()), ["old", "java", "new"]);
}

#[test]
fn messages_that_java_polled_are_not_imported() {
    let temp = Temp::new();
    // Java never reads what it has polled again, so neither may we.
    let file = JavaFile::new().block(1, b"garbage").polled().message(2, TIME, b"left").finish(100);
    let (result, queue) = import(&temp, &file);
    assert_eq!(result.unwrap(), 1);
    assert_eq!(drain(&queue), ["left"]);
}

#[test]
fn an_empty_java_queue_imports_nothing() {
    for file in [JavaFile::new(), JavaFile::new().message(1, TIME, b"polled").polled()] {
        let temp = Temp::new();
        let (result, queue) = import(&temp, &file.finish(0));
        assert_eq!(result.unwrap(), 0);
        assert!(queue.is_empty().unwrap());
    }
}

#[test]
fn a_checksum_of_zero_means_that_java_had_them_turned_off() {
    let temp = Temp::new();
    let mut body = TIME.to_le_bytes().to_vec();
    body.extend([7, 0, 0, 0, 2, 0, 0, 0, b'h', b'i']);
    let (result, queue) = import(&temp, &JavaFile::new().block(0, &body).finish(0));
    assert_eq!(result.unwrap(), 1);
    let message = queue.pop().unwrap().unwrap();
    assert_eq!((message.kind(), text(&message)), (7, "hi".into()));
}

#[test]
fn many_messages_are_imported_in_order() {
    let temp = Temp::new();
    // More than the 1 MiB that goes in one batch.
    let file = (0..3000u32)
        .fold(JavaFile::new(), |f, i| f.message(i as i32, TIME, &i.to_le_bytes().repeat(200)));
    let (result, queue) = import(&temp, &file.finish(0));
    assert_eq!(result.unwrap(), 3000);
    for (i, message) in (0..3000u32).zip(queue.pop_batch(3000).unwrap()) {
        assert_eq!(message.kind(), i);
        assert!(message.payload() == i.to_le_bytes().repeat(200));
    }
}

/// Files whose second block is damaged in one way or another.
fn damaged_files() -> Vec<Vec<u8>> {
    let good = JavaFile::new().message(1, TIME, b"good");
    let second = good.bytes.len();
    let good = good.message(2, TIME, b"damaged").message(3, TIME, b"after").finish(64);
    let mut files = Vec::new();
    let mut with = |at: usize, bytes: &[u8]| {
        let mut file = good.clone();
        file[second + at..second + at + bytes.len()].copy_from_slice(bytes);
        files.push(file);
    };
    with(8 + 16, b"D"); // data
    with(8, &[0xFF]); // timestamp
    with(4, &[1, 2, 3, 4]); // checksum
    with(0, &0u32.to_be_bytes()); // size: nothing, too little, too much
    with(0, &15u32.to_be_bytes());
    with(0, &1000u32.to_be_bytes());
    with(0, &u32::MAX.to_be_bytes());
    with(4, &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 99]); // length, no checksum
    files
}

#[test]
fn a_damaged_block_is_reported_with_its_place() {
    for (i, file) in damaged_files().iter().enumerate() {
        let temp = Temp::new();
        let (result, queue) = import(&temp, file);
        let place = 24 + 8 + 16 + 4;
        assert!(
            matches!(result, Err(Error::Corrupt { offset, .. }) if offset == place),
            "file {i}: {result:?}"
        );
        let got = drain(&queue);
        assert!(got.is_empty() || got == ["good"], "file {i}: {got:?}");
    }
}

/// `legacy::import`: "If this fails, for example with `Error::Corrupt` on a
/// damaged block, the messages before that point have been copied".
/// The header says that the queue ends before the last message does. All bytes
/// of it are there.
#[test]
fn a_block_that_goes_past_the_end_of_the_queue_is_damage() {
    for missing in [1, 8, 16] {
        let temp = Temp::new();
        let mut content =
            JavaFile::new().message(1, TIME, b"in").message(1, TIME, b"out").finish(0);
        let rear = content.len() as u64 - missing;
        content[8..16].copy_from_slice(&rear.to_be_bytes());
        let (result, queue) = import(&temp, &content);
        assert!(matches!(result, Err(Error::Corrupt { .. })), "{missing}: {result:?}");
        assert_eq!(drain(&queue), ["in"]);
    }
}

#[test]
fn messages_before_a_damaged_block_are_imported() {
    for file in damaged_files() {
        let temp = Temp::new();
        let (result, queue) = import(&temp, &file);
        assert!(result.is_err());
        assert_eq!(drain(&queue), ["good"]);
    }
}

#[test]
fn a_file_that_is_not_a_java_queue_is_not_imported() {
    let good = JavaFile::new().message(1, TIME, b"good").finish(0);
    let mut backwards = good.clone();
    backwards[..8].copy_from_slice(&40u64.to_be_bytes());
    backwards[8..16].copy_from_slice(&30u64.to_be_bytes());
    let mut into_header = good.clone();
    into_header[..8].copy_from_slice(&8u64.to_be_bytes());
    let cut_off = good[..good.len() - 1].to_vec();
    let pmqueue_file = {
        let temp = Temp::new();
        fast().open(temp.path()).unwrap().push("a").unwrap();
        std::fs::read(temp.path()).unwrap()
    };
    let text = b"Just some text, longer than a header.".to_vec();
    for file in [vec![], good[..23].to_vec(), backwards, into_header, cut_off, pmqueue_file, text] {
        let temp = Temp::new();
        let (result, queue) = import(&temp, &file);
        assert!(matches!(result, Err(Error::NotAQueue)), "{result:?}");
        assert!(queue.is_empty().unwrap());
    }
}

#[test]
fn a_missing_file_is_an_io_error() {
    let temp = Temp::new();
    let queue = fast().open(temp.path()).unwrap();
    assert!(matches!(legacy::import(temp.file("missing"), &queue), Err(Error::Io(_))));
    assert!(!temp.file("missing").exists());
}

fn opening_is_refused(path: &Path) {
    let before = std::fs::read(path).unwrap();
    let result = Queue::open(path);
    assert!(matches!(result, Err(Error::LegacyJavaFile)), "{result:?}");
    assert!(std::fs::read(path).unwrap() == before, "the file was changed");
}

#[test]
fn opening_a_java_file_as_a_queue_is_refused_and_leaves_it_alone() {
    let temp = Temp::new();
    for file in [
        JavaFile::new(),
        JavaFile::new().message(1, TIME, b"a"),
        JavaFile::new().message(1, TIME, b"a").polled(),
    ] {
        std::fs::write(temp.path(), file.finish(0)).unwrap();
        opening_is_refused(&temp.path());
    }
}

/// `fixtures/java-queue.dat` was written by the Java version itself (commit
/// db0e464, OpenJDK 21, x86-64) with a program that did this:
///
/// ```java
/// PersistentMessageQueue q = new PersistentMessageQueue("java-queue.dat");
/// q.offer(new Message("polled before closing".getBytes("UTF-8"), 1));
/// q.offer(new Message("hello from Java".getBytes("UTF-8"), 2));
/// q.offer(new Message(new byte[0], 0));
/// q.offer(new Message(all, -1));                 // the bytes 0 to 255
/// q.offer(new Message(big, Integer.MIN_VALUE));  // 1500 bytes, byte i is i % 251
/// q.offer(new Message("last".getBytes("UTF-8"), Integer.MAX_VALUE));
/// q.poll();
/// q.close();
/// ```
///
/// Java allocates 1 MiB in advance. The file was cut off at its rear offset.
#[test]
fn a_file_written_by_the_java_version_is_imported() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/java-queue.dat");
    opening_is_refused(&path);
    let temp = Temp::new();
    let (result, queue) = import(&temp, &std::fs::read(path).unwrap());
    assert_eq!(result.unwrap(), 5);

    let all: Vec<u8> = (0..=255).collect();
    let big: Vec<u8> = (0..1500).map(|i| (i % 251) as u8).collect();
    let want: [(NewMessage, u64); 5] = [
        (NewMessage::new(b"hello from Java").kind(2), 1797977380570),
        (NewMessage::new(b"").kind(0), 1797977380573),
        (NewMessage::new(&all).kind(-1i32 as u32), 1797977380577),
        (NewMessage::new(&big).kind(i32::MIN as u32), 1797977380580),
        (NewMessage::new(b"last").kind(i32::MAX as u32), 1797977380583),
    ];
    let messages = queue.claim_batch(9, Duration::from_secs(600)).unwrap();
    let got: Vec<_> = messages
        .iter()
        .map(|m| (NewMessage::new(m.payload()).kind(m.kind()), time_ms(m)))
        .collect();
    assert_eq!(got, want);
}
