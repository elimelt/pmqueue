//! The command line tool, run as a user would run it.

use std::io::Write;
use std::process::{Command, Output, Stdio};

fn pmqueue(args: &[&str], stdin: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pmqueue"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A command that doesn't read its input may be gone already.
    let _ = child.stdin.take().unwrap().write_all(stdin);
    child.wait_with_output().unwrap()
}

fn ok(args: &[&str], stdin: &[u8]) -> String {
    let out = pmqueue(args, stdin);
    assert!(out.status.success(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn messages_go_in_and_come_out_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("q.pmq");
    let file = path.to_str().unwrap();
    ok(&["push", file, "one", "two"], b"");
    ok(&["push", file, "--kind", "7"], b"three\nwith a line break");
    ok(&["push", file, "--lines"], b"four\nfive\n");
    assert!(ok(&["stats", file], b"").starts_with("ready      5\n"));
    assert_eq!(ok(&["verify", file], b""), "5 messages, all intact\n");
    assert_eq!(ok(&["pop", file], b""), "one\n");
    let rest = ok(&["pop", file, "--count", "9", "--wait", "0"], b"");
    assert_eq!(rest, "two\nthree\nwith a line break\nfour\nfive\n");
    assert_eq!(ok(&["pop", file], b""), "");
    ok(&["shrink", file], b"");
}

#[test]
fn a_java_queue_is_imported_into_a_new_file_only() {
    let dir = tempfile::tempdir().unwrap();
    let new = dir.path().join("new.pmq");
    let new = new.to_str().unwrap();
    let old = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/java-queue.dat");
    let said = ok(&["import", old, new], b"");
    assert!(said.starts_with("imported ") && said != "imported 0 messages\n", "{said}");
    assert!(!pmqueue(&["import", old, new], b"").status.success(), "would mix two queues");
}

#[test]
fn mistakes_are_reported_and_create_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("q.pmq");
    let file = path.to_str().unwrap();
    for args in [
        &["pop", file][..],
        &["stats", file],
        &["import", "/nonexistent", file],
        &["push", file, "--king", "7", "x"],
        &["push", file, "--kind", "x"],
        &["frobnicate", file],
        &[],
    ] {
        let out = pmqueue(args, b"");
        assert!(!out.status.success(), "{args:?}");
        assert!(!out.stderr.is_empty(), "{args:?}");
        assert!(!path.exists(), "{args:?} created a file");
    }
}

#[test]
fn a_file_name_without_a_directory_works() {
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pmqueue"));
        command.args(args).current_dir(dir.path()).output().unwrap()
    };
    assert!(run(&["push", "q.pmq", "here"]).status.success());
    assert_eq!(run(&["pop", "q.pmq"]).stdout, b"here\n");
    assert!(dir.path().join("q.pmq").exists());
}
