//! A small shell around the library, for looking at queues and for scripts.

use std::error::Error;
use std::io::{self, BufRead, ErrorKind, Read, Write};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use pmqueue::{NewMessage, Queue, legacy};

const USAGE: &str = "\
Usage: pmqueue <command> <file> [arguments]

  push <file> [--kind N] [message...]   add messages; without any, add standard
                                        input as one message
  push <file> [--kind N] --lines        add each line of standard input
  pop <file> [--count N] [--wait SECS]  print and remove messages, one per line
  stats <file>                          show counts and sizes
  verify <file>                         check every message against its checksum
  skip-damaged <file>                   drop messages at the front that can't be read
  shrink <file>                         give unused space back to the file system
  import <java file> <new file>         copy a queue written by the Java version

Every change is synced to disk before the command exits.
";

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    if args == ["--version"] {
        println!("pmqueue {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("pmqueue: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Result<()> {
    let [command, file, rest @ ..] = args else { return Err(USAGE.into()) };
    match (command.as_str(), rest) {
        ("push", rest) => push(file, rest),
        ("pop", rest) => pop(file, rest),
        ("stats", []) => {
            let s = open(file)?.stats()?;
            println!("ready      {}", s.ready);
            println!("in flight  {}", s.in_flight);
            println!("file size  {} bytes", s.file_size);
            println!("reusable   {} bytes", s.reusable);
            Ok(())
        }
        ("verify", []) => {
            println!("{} messages, all intact", open(file)?.verify()?);
            Ok(())
        }
        ("skip-damaged", []) => {
            println!("dropped {} messages", open(file)?.skip_damaged()?);
            Ok(())
        }
        ("shrink", []) => Ok(open(file)?.shrink()?),
        ("import", [new]) => {
            if Path::new(new).exists() {
                return Err(format!("{new} already exists").into());
            }
            let imported = Queue::open(new).and_then(|q| legacy::import(file, &q));
            if imported.is_err() {
                // Don't leave half a copy that looks like a whole one.
                let _ = std::fs::remove_file(new);
            }
            println!("imported {} messages", imported?);
            Ok(())
        }
        _ => Err(USAGE.into()),
    }
}

/// Opens an existing queue. Only `push` and `import` create one.
fn open(file: &str) -> Result<Queue> {
    if !Path::new(file).exists() {
        return Err(format!("{file}: no such file").into());
    }
    Ok(Queue::open(file)?)
}

fn number<T: std::str::FromStr>(flag: &str, value: Option<&String>) -> Result<T> {
    value.and_then(|v| v.parse().ok()).ok_or_else(|| format!("{flag} needs a number").into())
}

fn push(file: &str, args: &[String]) -> Result<()> {
    let (mut kind, mut lines, mut messages) = (0, false, Vec::new());
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--kind" => kind = number(arg, args.next())?,
            "--lines" => lines = true,
            "--" => messages.extend(args.by_ref().map(|m| m.clone().into_bytes())),
            flag if flag.starts_with("--") => return Err(format!("unknown option {flag}").into()),
            message => messages.push(message.as_bytes().to_vec()),
        }
    }
    let queue = Queue::open(file)?;
    let push = |batch: &[Vec<u8>]| {
        queue.push_batch(batch.iter().map(|m| NewMessage::new(m).kind(kind))).map(drop)
    };
    if lines {
        // In pieces, so that input of any length fits in memory.
        let mut stdin = io::stdin().lock().split(b'\n').peekable();
        while stdin.peek().is_some() {
            let batch: io::Result<Vec<_>> = stdin.by_ref().take(1024).collect();
            push(&batch?)?;
        }
        return Ok(());
    }
    if messages.is_empty() {
        let mut message = Vec::new();
        io::stdin().read_to_end(&mut message)?;
        messages.push(message);
    }
    Ok(push(&messages)?)
}

fn pop(file: &str, args: &[String]) -> Result<()> {
    let (mut count, mut wait) = (1u64, 0.0);
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--count" => count = number(arg, args.next())?,
            "--wait" => wait = number(arg, args.next())?,
            _ => return Err(USAGE.into()),
        }
    }
    let wait = Duration::try_from_secs_f64(wait)?;
    let queue = open(file)?;
    let mut out = io::stdout().lock();
    for _ in 0..count {
        // Removed only once it is written, so that a broken pipe loses nothing.
        let Some(message) = queue.claim_timeout(Duration::from_secs(60), wait)? else {
            break;
        };
        let written = out
            .write_all(message.payload())
            .and_then(|()| out.write_all(b"\n"))
            .and_then(|()| out.flush());
        match written {
            Ok(()) => message.ack()?,
            Err(e) if e.kind() == ErrorKind::BrokenPipe => break,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}
