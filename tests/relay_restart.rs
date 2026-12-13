//! The relay restarts itself onto a newer installed build, at a quiet moment.
//!
//! A real broker (in this process), a real relay process, a real `watch` process, and an "installed"
//! binary that is a copy of the test binary. The relay is made to believe it is an older build
//! (`AMB_RELAY_VERSION_OVERRIDE`, test only), so the installed copy, which really reports the
//! crate's version, is newer than it. The check interval and the quiet period are shortened by
//! environment; nothing else about the path differs from production.

mod common;

use agent_msg_bus::client::Client;
use agent_msg_bus::hub::{Auth, Hub};
use agent_msg_bus::server::{app, AppState};
use agent_msg_bus::store::Store;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_agent-msg-bus");
const VERSION: &str = env!("CARGO_PKG_VERSION");
const OLD: &str = "0.0.1";
const TOKEN: &str = "relay-restart-token";

fn scratch(name: &str) -> PathBuf {
    let d = common::scratch(&format!("amb-relayrestart-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d); // never inherit an earlier run's files
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

async fn broker(dir: &Path) -> String {
    let tokens = dir.join("tokens.json");
    std::fs::write(&tokens, format!(r#"{{"test":"{TOKEN}"}}"#)).unwrap();
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(Auth::from_file(tokens.to_str().unwrap()).unwrap()),
    };
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://127.0.0.1:{}", l.local_addr().unwrap().port());
    tokio::spawn(async move { axum::serve(l, app(state)).await.unwrap() });
    url
}

fn health(port: u16) -> Option<String> {
    let v = agent_msg_bus::hook::relay_health(&format!("127.0.0.1:{port}"), Duration::from_millis(500))?;
    v.get("version")?.as_str().map(str::to_string)
}

/// Kills what it was told about when the test ends, however it ends.
#[derive(Default)]
struct Cleanup {
    children: Vec<Child>,
    pids: Vec<u32>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        for c in &mut self.children {
            let _ = c.kill();
            let _ = c.wait();
        }
        for pid in &self.pids {
            #[cfg(windows)]
            let _ = Command::new("taskkill").args(["/PID", &pid.to_string(), "/F"]).output();
            #[cfg(unix)]
            let _ = Command::new("kill").arg(pid.to_string()).output();
        }
    }
}

struct Rig {
    port: u16,
    broker: String,
    log: PathBuf,
    clean: Cleanup,
    dir: PathBuf,
}

/// An installed binary: a copy of the build under test.
fn installed_copy(dir: &Path) -> PathBuf {
    let p = dir.join(if cfg!(windows) { "installed.exe" } else { "installed" });
    std::fs::copy(BIN, &p).unwrap();
    p
}

async fn start_relay(name: &str, installed: &Path, extra_env: &[(&str, &str)]) -> Rig {
    let dir = scratch(name);
    let broker = broker(&dir).await;
    let port = free_port();
    let log = dir.join("relay.log");
    let logf = std::fs::File::create(&log).unwrap();
    let mut c = Command::new(BIN);
    c.args(["--url", &broker, "--token", TOKEN, "relay", "--listen", &format!("127.0.0.1:{port}")])
        .env("HOME", &dir)
        .env("USERPROFILE", &dir)
        .env("AMB_INSTALLED_BINARY", installed)
        .env("AMB_RELAY_VERSION_OVERRIDE", OLD)
        .env("AMB_RELAY_RESTART_CHECK_MS", "200")
        .env("AMB_RELAY_RESTART_QUIET_MS", "300")
        .env("AMB_RELAY_RESTART_MAX_WAIT_MS", "5000")
        .env_remove("AMB_RELAY_SELF_RESTART")
        .env_remove("AMB_AUTO_UPDATE")
        .stdin(Stdio::null())
        .stdout(logf.try_clone().unwrap())
        .stderr(logf);
    for (k, v) in extra_env {
        c.env(k, v);
    }
    let child = c.spawn().unwrap();
    let mut rig = Rig { port, broker, log, clean: Cleanup::default(), dir };
    rig.clean.children.push(child);
    wait_for(Duration::from_secs(30), "the first relay to answer", || health(port).is_some());
    rig
}

fn wait_for(deadline: Duration, what: &str, mut ok: impl FnMut() -> bool) {
    let end = Instant::now() + deadline;
    while Instant::now() < end {
        if ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out after {deadline:?} waiting for {what}");
}

fn log_text(rig: &Rig) -> String {
    std::fs::read_to_string(&rig.log).unwrap_or_default()
}

/// A `watch` on `addr` through the relay: its stdout lines, each with the time it arrived.
fn start_watch(rig: &mut Rig, addr: &str) -> mpsc::Receiver<(Instant, String)> {
    let mut child = Command::new(BIN)
        .args(["watch", addr, "--no-repo", "--relay", &format!("127.0.0.1:{}", rig.port)])
        .env("HOME", &rig.dir)
        .env("USERPROFILE", &rig.dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let out = child.stdout.take().unwrap();
    rig.clean.children.push(child);
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(out).lines().map_while(Result::ok) {
            if tx.send((Instant::now(), line)).is_err() {
                break;
            }
        }
    });
    rx
}

fn next_line_with(rx: &mpsc::Receiver<(Instant, String)>, needle: &str, within: Duration) -> Option<Instant> {
    let end = Instant::now() + within;
    while let Some(left) = end.checked_duration_since(Instant::now()) {
        match rx.recv_timeout(left) {
            Ok((at, line)) if line.contains(needle) => return Some(at),
            Ok(_) => continue,
            Err(_) => return None,
        }
    }
    None
}

fn successor_pid(log: &str) -> Option<u32> {
    let rest = log.split("successor pid ").nth(1)?;
    rest.split(|c: char| !c.is_ascii_digit()).next()?.parse().ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_restarts_onto_a_newer_installed_build_and_a_watch_reconnects() {
    let installed_dir = scratch("installed");
    let installed = installed_copy(&installed_dir);
    // The first check comes 3 s after start, not 200 ms: on a slow runner (GitHub's Windows one,
    // 13 Dec 2026) the relay had already restarted before the starting version below was read.
    let mut rig = start_relay("restart", &installed, &[("AMB_RELAY_RESTART_CHECK_MS", "3000")]).await;
    let port = rig.port;
    assert_eq!(health(port).as_deref(), Some(OLD), "the relay should start out reporting the old build");

    let addr = "machine-a/restart";
    let c2 = Client::new(&rig.broker, TOKEN);
    tokio::task::spawn_blocking(move || {
        c2.register(addr, "s1", "machine-a", "r", "/x", 1).unwrap();
        c2.register("machine-a/sender", "s2", "machine-a", "r", "/x", 2).unwrap();
    })
    .await
    .unwrap();
    let rx = start_watch(&mut rig, addr);
    next_line_with(&rx, "connected", Duration::from_secs(30)).expect("the watch never connected");

    // The restart happens by itself. Record when the port stops answering and when it answers
    // again with the new version: that is the gap sessions see.
    let mut down_at: Option<Instant> = None;
    let mut up_at: Option<Instant> = None;
    let end = Instant::now() + Duration::from_secs(60);
    while Instant::now() < end {
        match health(port).as_deref() {
            Some(v) if v == VERSION => {
                up_at = Some(Instant::now());
                break;
            }
            Some(_) => {}
            None => {
                down_at.get_or_insert_with(Instant::now);
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let up_at = up_at.expect("the port never answered again with the installed build's version");
    let log = log_text(&rig);
    if let Some(pid) = successor_pid(&log) {
        rig.clean.pids.push(pid);
    }
    assert!(log.contains("restarting onto"), "the restart was not logged:\n{log}");
    assert!(log.contains(VERSION) && log.contains(OLD), "the log does not name both builds:\n{log}");

    // The watch notices the relay going and reconnects by itself. A quick reconnect prints nothing
    // (it only says "connected" after an outage it announced), so the proof is mail: one sent the
    // moment the new relay answers is delivered once the watch is back.
    next_line_with(&rx, "reconnecting", Duration::from_secs(30))
        .expect("the watch never noticed the relay going");
    let c = Client::new(&rig.broker, TOKEN);
    tokio::task::spawn_blocking(move || {
        c.send("machine-a/sender", addr, "fyi", "after the restart", "", "").unwrap()
    })
    .await
    .unwrap();
    let delivered = next_line_with(&rx, "after the restart", Duration::from_secs(60))
        .expect("mail did not arrive through the restarted relay: the watch did not reconnect");

    // Measured, for the record: `cargo test -- --nocapture` prints it.
    eprintln!(
        "MEASURED port unanswered for {:?}; mail sent when the new relay answered reached the watch {:?} later",
        down_at.map(|d| up_at.duration_since(d)),
        delivered.checked_duration_since(up_at),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_opt_out_keeps_the_relay_where_it_is() {
    let installed_dir = scratch("optout-installed");
    let installed = installed_copy(&installed_dir);
    let rig = start_relay("optout", &installed, &[("AMB_RELAY_SELF_RESTART", "0")]).await;

    // Skip-reason: proving an absence takes a wait; 1.5 s is several check intervals (200 ms) and
    // the whole quiet period (300 ms) over.
    std::thread::sleep(Duration::from_millis(1500));

    assert_eq!(health(rig.port).as_deref(), Some(OLD), "restarted although switched off");
    assert!(!log_text(&rig).contains("restarting onto"));
}

/// Windows only: elsewhere the relay replaces itself in place, and a binary that cannot serve ends
/// the relay (the supervisor starts it again).
#[cfg(windows)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successor_that_does_not_come_up_leaves_the_old_relay_serving() {
    let dir = scratch("broken-installed");
    // Reports a newer version, serves nothing.
    let broken = dir.join("installed.cmd");
    std::fs::write(&broken, "@echo agent-msg-bus 9.9.9\r\n").unwrap();
    let mut rig = start_relay("broken", &broken, &[]).await;

    wait_for(Duration::from_secs(60), "the failed handover to be logged", || {
        log_text(&rig).contains("did not come up")
    });
    if let Some(pid) = successor_pid(&log_text(&rig)) {
        rig.clean.pids.push(pid);
    }
    wait_for(Duration::from_secs(30), "the old relay to serve again", || {
        health(rig.port).as_deref() == Some(OLD)
    });
}
