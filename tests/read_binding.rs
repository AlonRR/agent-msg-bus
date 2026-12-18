//! `serve --read-binding` and `--read-enforce`: a token reads only its own machine's mail.
//!
//! The token binding covers what a token DOES. Reading was open: any valid token could read any
//! mailbox (`/messages`), list undeliverable mail from every machine with its bodies (`/orphans`),
//! and retire every machine's stale addresses (`/prune`). These run the real `serve` with its real
//! flags, because which machine is limited is decided there, and because in `warn` mode the broker's
//! log is the only place that says anything.

mod common;

use agent_msg_bus::store::{Registration, Store};
use serde_json::{json, Value};
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};

const TOKEN_A: &str = "read-binding-token-a"; // secret-gate: allow
const TOKEN_B: &str = "read-binding-token-b"; // secret-gate: allow
static N: AtomicU32 = AtomicU32::new(0);

struct Broker {
    base: String,
    dir: PathBuf,
    child: Child,
    /// Held open: `serve` prints more lines after the first, and a print to a closed pipe ends it.
    _stdout: std::io::BufReader<std::process::ChildStdout>,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Broker {
    /// What the broker has logged so far. A request's line is written before its answer is sent.
    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.join("log")).unwrap()
    }

    fn db(&self) -> PathBuf {
        self.dir.join("bus.db")
    }
}

fn dir() -> PathBuf {
    let dir = common::scratch(&format!("amb-readbind-{}-{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst)));
    let _ = std::fs::remove_dir_all(&dir); // never inherit an earlier run's files
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("tokens.json"), format!(r#"{{"machine-a":"{TOKEN_A}","machine-b":"{TOKEN_B}"}}"#)).unwrap();
    dir
}

fn serve(dir: &Path, port: u16, flags: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"));
    c.args(["serve", "--listen", &format!("127.0.0.1:{port}"), "--db"]).arg(dir.join("bus.db")).args(flags);
    c
}

fn start_in(dir: PathBuf, flags: &[&str]) -> Broker {
    for _attempt in 0..5 {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let log = std::fs::File::create(dir.join("log")).unwrap();
        let mut child = serve(&dir, port, flags)
            .arg("--tokens")
            .arg(dir.join("tokens.json"))
            .stdout(Stdio::piped())
            .stderr(log)
            .spawn()
            .unwrap();
        // Printed once the port is bound, so this broker holds it. No line: it exited.
        let mut line = String::new();
        let mut stdout = std::io::BufReader::new(child.stdout.take().unwrap());
        stdout.read_line(&mut line).unwrap();
        if line.contains("listening on") {
            return Broker { base: format!("http://127.0.0.1:{port}"), dir, child, _stdout: stdout };
        }
        let _ = child.kill();
        let _ = child.wait();
        let why = std::fs::read_to_string(dir.join("log")).unwrap();
        assert!(why.contains("cannot bind"), "serve did not start: {why}");
    }
    panic!("serve lost its port five times running");
}

fn start(flags: &[&str]) -> Broker {
    start_in(dir(), flags)
}

fn answer(resp: Result<ureq::Response, ureq::Error>) -> (u16, Value) {
    let (code, text) = match resp {
        Ok(r) => (r.status(), r.into_string().unwrap()),
        Err(ureq::Error::Status(c, r)) => (c, r.into_string().unwrap()),
        Err(e) => panic!("transport error: {e}"),
    };
    (code, serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

fn get(b: &Broker, token: &str, path: &str) -> (u16, Value) {
    answer(ureq::get(&format!("{}{path}", b.base)).set("Authorization", &format!("Bearer {token}")).call())
}

fn post(b: &Broker, token: &str, path: &str, body: Value) -> (u16, Value) {
    answer(ureq::post(&format!("{}{path}", b.base)).set("Authorization", &format!("Bearer {token}")).send_json(body))
}

fn ok(r: (u16, Value)) -> Value {
    assert_eq!(r.0, 200, "{}", r.1);
    r.1
}

fn register(b: &Broker, token: &str, addr: &str) {
    ok(post(b, token, "/register", json!({"addr": addr})));
}

fn send(b: &Broker, token: &str, from: &str, to: &str, subject: &str) {
    ok(post(b, token, "/send", json!({"from": from, "to": to, "subject": subject, "body": "b"})));
}

/// A broker with one message waiting in machine-b's mailbox.
fn with_mail(flags: &[&str]) -> Broker {
    let b = start(flags);
    register(&b, TOKEN_B, "machine-b/inbox");
    send(&b, TOKEN_B, "machine-b/peer", "machine-b/inbox", "private");
    b
}

/// The log lines about a read of another machine's mail, not the lines `serve` prints at start.
fn read_lines(b: &Broker) -> Vec<String> {
    b.log().lines().filter(|l| l.contains("read binding, ")).map(str::to_string).collect()
}

// ---- /messages ------------------------------------------------------------------

#[test]
fn by_default_a_cross_machine_read_answers_as_before_and_is_logged() {
    let b = with_mail(&[]);
    ok(get(&b, TOKEN_B, "/messages?addr=machine-b/inbox&unread=1"));
    assert!(read_lines(&b).is_empty(), "its own mailbox was logged: {:?}", read_lines(&b));
    let v = ok(get(&b, TOKEN_A, "/messages?addr=machine-b/inbox&unread=1"));
    assert_eq!(v["messages"].as_array().unwrap().len(), 1, "{v}");
    assert!(v.get("binding_warning").is_none(), "warn mode is for the operator's log only: {v}");
    let l = read_lines(&b);
    assert_eq!(l.len(), 1, "{l:?}");
    assert!(l[0].contains("/messages") && l[0].contains("machine-a") && l[0].contains("machine-b/inbox"), "{l:?}");
}

#[test]
fn enforced_a_read_of_another_machines_mailbox_is_refused_in_every_form() {
    let b = with_mail(&["--read-binding", "enforce"]);
    for q in [
        "addr=machine-b/inbox",
        "addr=machine-b/inbox&unread=1",
        "addr=machine-b/inbox&drained=1",
        "addr=*/inbox",
        "addr=*",
        "addr=machine-*/inbox",
        "addr=machine-ab/inbox",
    ] {
        let (c, v) = get(&b, TOKEN_A, &format!("/messages?{q}"));
        assert_eq!(c, 403, "{q}: {v}");
        assert!(v["error"].as_str().unwrap_or_default().contains("machine-a"), "{q}: {v}");
        assert!(!v.to_string().contains("private"), "{q}: {v}");
    }
    let v = ok(get(&b, TOKEN_B, "/messages?addr=machine-b/inbox&unread=1"));
    assert_eq!(v["messages"].as_array().unwrap().len(), 1, "its own mailbox: {v}");
}

/// The bridge's case: one machine's token is limited from the start, the rest are only logged.
#[test]
fn read_enforce_limits_the_named_machine_and_only_logs_the_others() {
    let b = with_mail(&["--read-enforce", "machine-a"]);
    register(&b, TOKEN_A, "machine-a/inbox");
    assert_eq!(get(&b, TOKEN_A, "/messages?addr=machine-b/inbox").0, 403);
    ok(get(&b, TOKEN_A, "/messages?addr=machine-a/inbox"));
    ok(get(&b, TOKEN_B, "/messages?addr=machine-a/inbox"));
    assert_eq!(read_lines(&b).len(), 2, "one refused, one let through: {:?}", read_lines(&b));
}

/// A held message is mail too, and `/timers` answers with its body.
#[test]
fn timers_follow_the_same_limit() {
    for (flags, code) in [(&["--read-enforce", "machine-a"][..], 403), (&[][..], 200)] {
        let b = with_mail(flags);
        ok(post(&b, TOKEN_B, "/timer", serde_json::json!({
            "from": "machine-b/inbox", "to": "machine-b/inbox", "kind": "timer", "subject": "later", "body": "held text", "in_secs": 3600
        })));
        let v = ok(get(&b, TOKEN_B, "/timers?addr=machine-b/inbox"));
        assert!(v.to_string().contains("held text"), "its own timers: {v}");
        assert!(read_lines(&b).is_empty(), "its own timers were logged: {:?}", read_lines(&b));

        let (c, v) = get(&b, TOKEN_A, "/timers?addr=machine-b/inbox");
        assert_eq!(c, code, "{flags:?}: {v}");
        assert_eq!(v.to_string().contains("held text"), code == 200, "{flags:?}: {v}");
        let l = read_lines(&b);
        assert!(l.len() == 1 && l[0].contains("/timers"), "{flags:?}: {l:?}");
    }
}

/// Reading a mailbox stamps it as active, which holds off its drain. A refused read must not.
#[test]
fn a_refused_read_does_not_touch_the_drain_clock() {
    let d = dir();
    let session = "machine-b/repo.aaaaaaaa";
    {
        let s = Store::open(d.join("bus.db").to_str().unwrap()).unwrap();
        for addr in [session, "machine-b/repo"] {
            s.register(&Registration {
                addr: addr.into(),
                session_id: "s".into(),
                machine: "machine-b".into(),
                repo: "repo".into(),
                cwd: "/x".into(),
                pid: 1,
                version: "t".into(),
            })
            .unwrap();
        }
        s.note_subscription(session, Some("machine-b/repo")).unwrap();
        s.note_disconnect(session, time::OffsetDateTime::now_utc() - time::Duration::hours(1)).unwrap();
    }
    let b = start_in(d, &["--read-enforce", "machine-a"]);
    let clock = || -> Option<String> {
        rusqlite::Connection::open(b.db())
            .unwrap()
            .query_row("SELECT disconnected_at FROM drainable WHERE addr = ?1", [session], |r| r.get(0))
            .unwrap()
    };
    let before = clock();
    assert!(before.is_some());
    assert_eq!(get(&b, TOKEN_A, &format!("/messages?addr={session}")).0, 403);
    assert_eq!(clock(), before, "a refused read counted as activity");
    ok(get(&b, TOKEN_B, &format!("/messages?addr={session}")));
    assert_ne!(clock(), before, "the check must see a read that does count");
}

// ---- /orphans --------------------------------------------------------------------

fn orphan_subjects(b: &Broker, token: &str, limit: usize) -> Vec<String> {
    let v = ok(get(b, token, &format!("/orphans?limit={limit}")));
    v["orphans"].as_array().unwrap().iter().map(|m| m["subject"].as_str().unwrap().to_string()).collect()
}

/// Three undeliverable messages. The newest two are machine-b's own.
fn with_orphans(flags: &[&str]) -> Broker {
    let b = start(flags);
    send(&b, TOKEN_B, "machine-b/x", "machine-a/nobody", "to a");
    send(&b, TOKEN_A, "machine-a/x", "machine-bb/typo", "mistyped by a");
    send(&b, TOKEN_B, "machine-b/x", "machine-b/nobody", "b one");
    send(&b, TOKEN_B, "machine-b/x", "machine-b/nobody", "b two");
    b
}

#[test]
fn enforced_orphans_lists_only_mail_to_or_from_the_tokens_machine() {
    let b = with_orphans(&["--read-enforce", "machine-a"]);
    assert_eq!(orphan_subjects(&b, TOKEN_A, 50), ["mistyped by a", "to a"]);
    assert_eq!(orphan_subjects(&b, TOKEN_A, 2).len(), 2, "the limit counted mail it was not shown");
    assert_eq!(orphan_subjects(&b, TOKEN_B, 50).len(), 4, "machine-b is not limited");
}

#[test]
fn by_default_orphans_lists_everything_and_logs_that_it_would_not() {
    let b = with_orphans(&[]);
    assert_eq!(orphan_subjects(&b, TOKEN_A, 50).len(), 4);
    let l = read_lines(&b);
    assert_eq!(l.len(), 1, "{l:?}");
    assert!(l[0].contains("/orphans") && l[0].contains("machine-a"), "{l:?}");
    assert!(!l[0].contains("  "), "{l:?}");
}

// ---- /prune ----------------------------------------------------------------------

/// Everything registered before tomorrow counts as stale, so the test needs no old rows.
fn prune(b: &Broker, token: &str, dry_run: bool) -> Vec<String> {
    let v = ok(post(b, token, "/prune", json!({"older_than_days": -1, "dry_run": dry_run})));
    let key = if dry_run { "would_forget" } else { "forgot" };
    v[key].as_array().unwrap().iter().map(|a| a.as_str().unwrap().to_string()).collect()
}

fn with_stale(flags: &[&str]) -> Broker {
    let b = start(flags);
    register(&b, TOKEN_A, "machine-a/old");
    register(&b, TOKEN_B, "machine-b/old");
    b
}

#[test]
fn enforced_prune_retires_only_the_tokens_own_addresses() {
    let b = with_stale(&["--read-enforce", "machine-a"]);
    assert_eq!(prune(&b, TOKEN_A, true), ["machine-a/old"]);
    assert_eq!(prune(&b, TOKEN_A, false), ["machine-a/old"]);
    let known = ok(get(&b, TOKEN_A, "/peers?all=1")).to_string();
    assert!(known.contains("machine-b/old") && !known.contains("machine-a/old"), "{known}");
    assert_eq!(prune(&b, TOKEN_B, true), ["machine-b/old"]);
}

#[test]
fn by_default_prune_is_as_before_and_logs_what_it_would_keep() {
    let b = with_stale(&[]);
    assert_eq!(prune(&b, TOKEN_A, true), ["machine-a/old", "machine-b/old"]);
    let l = read_lines(&b);
    assert_eq!(l.len(), 1, "{l:?}");
    assert!(l[0].contains("/prune") && l[0].contains("machine-a"), "{l:?}");
    assert_eq!(prune(&b, TOKEN_A, false).len(), 2);
}

// ---- what stays open, and starting -------------------------------------------------

#[test]
fn enforced_the_peers_list_and_sending_across_stay_open() {
    let b = with_mail(&["--read-binding", "enforce"]);
    assert!(ok(get(&b, TOKEN_A, "/peers")).to_string().contains("machine-b/inbox"));
    send(&b, TOKEN_A, "machine-a/x", "machine-b/inbox", "hello");
}

/// The read limit does not switch the token binding on, nor the reverse.
#[test]
fn the_two_bindings_are_independent() {
    let b = with_mail(&["--read-binding", "enforce"]);
    let v = ok(post(&b, TOKEN_A, "/send", json!({"from": "machine-b/x", "to": "machine-a/y", "subject": "s"})));
    assert!(v["binding_warning"].is_string(), "{v}");
    let b = with_mail(&["--token-binding", "enforce"]);
    ok(get(&b, TOKEN_A, "/messages?addr=machine-b/inbox"));
}

fn refuses_to_start(flags: &[&str], tokens: bool) -> String {
    let d = dir();
    let mut c = serve(&d, 0, flags);
    if tokens {
        c.arg("--tokens").arg(d.join("tokens.json"));
    }
    // Output goes to a file and the wait is bounded, so a `serve` that does start fails this test.
    let mut child = c.stdout(Stdio::null()).stderr(std::fs::File::create(d.join("log")).unwrap()).spawn().unwrap();
    let until = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let status = loop {
        match child.try_wait().unwrap() {
            Some(s) => break Some(s),
            None if std::time::Instant::now() > until => break None,
            None => std::thread::sleep(std::time::Duration::from_millis(20)),
        }
    };
    let _ = child.kill();
    let _ = child.wait();
    let log = std::fs::read_to_string(d.join("log")).unwrap();
    assert!(status.is_some_and(|s| !s.success()), "{flags:?} started: {log}");
    log
}

#[test]
fn a_machine_with_no_token_cannot_be_named() {
    let why = refuses_to_start(&["--read-enforce", "machine-a", "--read-enforce", "machine-typo"], true);
    assert!(why.contains("machine-typo") && why.contains("no token"), "{why}");
}

#[test]
fn read_enforce_without_tokens_refuses_to_start() {
    let why = refuses_to_start(&["--insecure-no-auth", "--read-enforce", "machine-a"], false);
    assert!(why.contains("--insecure-no-auth") && why.contains("--read-enforce") && why.contains("no token"), "{why}");
}
