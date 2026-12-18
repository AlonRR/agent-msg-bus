//! A real `serve` on a free port with its own database and tokens, the host commands run against
//! its database file, and the few HTTP calls the group and send-list tests make.

#![allow(dead_code)]

use serde_json::{json, Value};
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};

pub const TOKEN_A: &str = "list-token-a"; // secret-gate: allow
pub const TOKEN_B: &str = "list-token-b"; // secret-gate: allow
pub const TOKEN_C: &str = "list-token-c"; // secret-gate: allow
static N: AtomicU32 = AtomicU32::new(0);

pub struct Broker {
    pub base: String,
    pub dir: PathBuf,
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
    pub fn log(&self) -> String {
        std::fs::read_to_string(self.dir.join("log")).unwrap_or_default()
    }

    pub fn db(&self) -> PathBuf {
        self.dir.join("bus.db")
    }

    /// `agent-msg-bus group ...` at the host, on this broker's database. (exit success, stdout, stderr)
    pub fn host(&self, args: &[&str]) -> (bool, String, String) {
        host_in(&self.db(), args)
    }

    pub fn get(&self, token: &str, path: &str) -> (u16, Value) {
        answer(ureq::get(&format!("{}{path}", self.base)).set("Authorization", &format!("Bearer {token}")).call())
    }

    pub fn post(&self, token: &str, path: &str, body: Value) -> (u16, Value) {
        answer(ureq::post(&format!("{}{path}", self.base)).set("Authorization", &format!("Bearer {token}")).send_json(body))
    }

    pub fn register(&self, token: &str, addr: &str) {
        let (c, v) = self.post(token, "/register", json!({"addr": addr, "machine": addr.split('/').next().unwrap()}));
        assert_eq!(c, 200, "{v}");
    }

    /// A send as `from`, with the token's own machine; (status, reply).
    pub fn send(&self, token: &str, from: &str, to: &str, subject: &str) -> (u16, Value) {
        self.post(token, "/send", json!({"from": from, "to": to, "kind": "fyi", "subject": subject, "body": "b"}))
    }

    /// The subjects waiting unread in `addr`'s mailbox.
    pub fn unread(&self, token: &str, addr: &str) -> Vec<String> {
        let (c, v) = self.get(token, &format!("/messages?addr={addr}&unread=1&limit=100"));
        assert_eq!(c, 200, "{v}");
        v["messages"].as_array().unwrap().iter().map(|m| m["subject"].as_str().unwrap().to_string()).collect()
    }

    /// Every message the store holds, whoever it is for: the file itself.
    pub fn stored(&self) -> i64 {
        let conn = rusqlite::Connection::open(self.db()).unwrap();
        conn.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0)).unwrap()
    }
}

pub fn host_in(db: &Path, args: &[&str]) -> (bool, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"))
        .arg("group")
        .args(args)
        .arg("--db")
        .arg(db)
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

pub fn answer(resp: Result<ureq::Response, ureq::Error>) -> (u16, Value) {
    let (code, text) = match resp {
        Ok(r) => (r.status(), r.into_string().unwrap()),
        Err(ureq::Error::Status(c, r)) => (c, r.into_string().unwrap()),
        Err(e) => panic!("transport error: {e}"),
    };
    (code, serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

pub fn dir() -> PathBuf {
    let dir = super::scratch(&format!("amb-lists-{}-{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst)));
    let _ = std::fs::remove_dir_all(&dir); // never inherit an earlier run's files
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("tokens.json"),
        format!(r#"{{"machine-a":"{TOKEN_A}","machine-b":"{TOKEN_B}","machine-c":"{TOKEN_C}"}}"#),
    )
    .unwrap();
    dir
}

pub fn serve_cmd(dir: &Path, port: u16, flags: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"));
    c.args(["serve", "--listen", &format!("127.0.0.1:{port}"), "--db"]).arg(dir.join("bus.db")).args(flags);
    c
}

pub fn start(flags: &[&str]) -> Broker {
    start_in(dir(), flags)
}

pub fn start_in(dir: PathBuf, flags: &[&str]) -> Broker {
    for _attempt in 0..5 {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let log = std::fs::File::create(dir.join("log")).unwrap();
        let mut child = serve_cmd(&dir, port, flags)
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

/// What `serve` says when it refuses to start with these flags and this tokens file. Waits on the
/// process from a second thread, so a `serve` that does start fails the test after 30 s, not hangs it.
pub fn refuses_to_start(dir: &Path, flags: &[&str], tokens: bool) -> String {
    let mut c = serve_cmd(dir, 0, flags);
    if tokens {
        c.arg("--tokens").arg(dir.join("tokens.json"));
    }
    let mut child = c.stdout(Stdio::null()).stderr(std::fs::File::create(dir.join("log")).unwrap()).spawn().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let pid = child.id();
    let waiter = std::thread::spawn(move || {
        let status = child.wait();
        let _ = tx.send(status);
    });
    let status = rx.recv_timeout(std::time::Duration::from_secs(30));
    if status.is_err() {
        // Still running: it started. Stop only the process this test started.
        let _ = Command::new(if cfg!(windows) { "taskkill" } else { "kill" })
            .args(if cfg!(windows) { vec!["/F".to_string(), "/PID".to_string(), pid.to_string()] } else { vec![pid.to_string()] })
            .output();
        let _ = waiter.join();
    }
    let log = std::fs::read_to_string(dir.join("log")).unwrap();
    assert!(matches!(status, Ok(Ok(s)) if !s.success()), "{flags:?} started or hung: {log}");
    log
}
