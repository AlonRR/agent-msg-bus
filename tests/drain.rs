//! Draining a gone session's mail, through a real broker over a real socket
//! (docs/session-mailboxes.md, increment 2): the clock a disconnect starts, the sweep, the take-back
//! on return, and the broker's own address.
//!
//! The sweep is driven directly with an injected wall-clock time, so no test waits out a grace. The
//! one test that does wait runs the real `serve` with a one second grace and polls for the result.

mod common;

use agent_msg_bus::client::{urlencode, Client};
use agent_msg_bus::hub::{Auth, Hub};
use agent_msg_bus::server::{app, parse_duration, sweep_drains, AppState};
use agent_msg_bus::store::{Store, DRAIN_FROM};
use futures_util::StreamExt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use time::OffsetDateTime;
use tokio_tungstenite::tungstenite;

const TOKEN: &str = "drain-test-token"; // secret-gate: allow
const REPO: &str = "machine-a/repo";
const S1: &str = "machine-a/repo.aaaaaaaa";
const S2: &str = "machine-a/repo.bbbbbbbb";
const SENDER: &str = "machine-a/sender";
const GRACE: Duration = Duration::from_secs(30 * 60);
static N: AtomicU32 = AtomicU32::new(0);

struct Harness {
    base: String,
    state: AppState,
    dir: std::path::PathBuf,
}

impl Harness {
    fn client(&self) -> Client {
        Client::new(&self.base, TOKEN)
    }
    fn url(&self, addr: &str, member_of: Option<&str>) -> String {
        let host = self.base.strip_prefix("http://").unwrap();
        let mut u = format!("ws://{host}/sub?addr={}&token={TOKEN}", urlencode(addr));
        if let Some(m) = member_of {
            u.push_str(&format!("&member_of={}", urlencode(m)));
        }
        u
    }
    fn store(&self) -> std::sync::MutexGuard<'_, Store> {
        self.state.store.lock().unwrap()
    }
}

fn scratch(tag: &str) -> std::path::PathBuf {
    let n = N.fetch_add(1, Ordering::SeqCst);
    let dir = common::scratch(&format!("amb-drain-{tag}-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir); // never inherit an earlier run's files
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("tokens.json"), format!(r#"{{"machine-a":"{TOKEN}"}}"#)).unwrap();
    dir
}

/// A broker over the database in `dir`: what a broker restart looks like when called twice on one.
async fn start_in(dir: &std::path::Path) -> Harness {
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(Auth::from_file(dir.join("tokens.json").to_str().unwrap()).unwrap()),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let st = state.clone();
    tokio::spawn(async move {
        axum::serve(listener, app(st)).await.unwrap();
    });
    Harness { base: format!("http://127.0.0.1:{port}"), state, dir: dir.to_path_buf() }
}

/// Every address registered with no repo name, as a client before 0.5.0 does it: nothing is
/// drainable until a socket subscribes as a member, which is what the tests of that path want.
async fn start() -> Harness {
    start_registered_as("").await
}

/// Every address registered with the repo's name, as the 0.5.0 hook does it: the session addresses
/// are drainable without ever subscribing.
async fn start_with_repo() -> Harness {
    start_registered_as("repo").await
}

async fn start_registered_as(repo: &'static str) -> Harness {
    let h = start_in(&scratch("b")).await;
    let c = h.client();
    blocking(move || {
        for (i, a) in [REPO, S1, S2, SENDER].iter().enumerate() {
            c.register(a, &format!("s{i}"), "machine-a", repo, "/x", i as i64).unwrap();
        }
    })
    .await;
    h
}

async fn blocking<F, R>(f: F) -> R
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    tokio::task::spawn_blocking(f).await.unwrap()
}

type Sock = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(h: &Harness, addr: &str, member_of: Option<&str>) -> Sock {
    let (s, _) = tokio_tungstenite::connect_async(h.url(addr, member_of)).await.unwrap();
    s
}

async fn next_text(sock: &mut Sock, within: Duration) -> Option<serde_json::Value> {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero() {
            return None;
        }
        match tokio::time::timeout(left, sock.next()).await {
            Ok(Some(Ok(tungstenite::Message::Text(t)))) => return Some(serde_json::from_str(&t).unwrap()),
            Ok(Some(Ok(_))) => continue,
            _ => return None,
        }
    }
}

const WAIT: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(500);

/// Polls `cond` until it holds or `WAIT` passes: the broker learns of a closed socket on its own task.
async fn until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + WAIT;
    while !cond() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Connects `addr` as a member of the repo, then closes the socket and waits for the broker to
/// notice, which is what starts the clock.
async fn join_and_leave(h: &Harness, addr: &'static str) {
    let mut s = connect(h, addr, Some(REPO)).await;
    s.close(None).await.unwrap();
    drop(s);
    until(&format!("{addr}'s clock to start"), || h.store().disconnected_at(addr).unwrap().is_some()).await;
}

async fn send(h: &Harness, to: &'static str, subject: &'static str) -> String {
    let c = h.client();
    blocking(move || c.send(SENDER, to, "fyi", subject, "b", "").unwrap()).await
}

fn later(by: Duration) -> OffsetDateTime {
    OffsetDateTime::now_utc() + by
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_socket_closing_starts_the_clock_and_a_reconnect_stops_it() {
    let h = start().await;
    let mut s = connect(&h, S1, Some(REPO)).await;
    until("S1 to be drainable", || h.store().is_drainable(S1).unwrap()).await;
    assert_eq!(h.store().disconnected_at(S1).unwrap(), None, "connected: no clock");
    s.close(None).await.unwrap();
    drop(s);
    until("the clock to start", || h.store().disconnected_at(S1).unwrap().is_some()).await;

    let _again = connect(&h, S1, Some(REPO)).await;
    until("the clock to stop", || h.store().disconnected_at(S1).unwrap().is_none()).await;
    // Past any grace, but it has a socket, so nothing drains.
    assert!(sweep_drains(&h.state, later(Duration::from_secs(3600)), GRACE).is_empty());
    assert!(!h.store().is_drained(S1).unwrap());
}

#[test]
fn a_socket_displaced_by_a_forced_claim_does_not_say_the_address_is_free() {
    // `release` is what starts the clock, so a displaced socket's exit must report that it freed
    // nothing: the new socket holds the address.
    let hub = Hub::new();
    let (old, _rx_old) = hub.claim(S1, false, Some(REPO)).unwrap();
    let (new, _rx_new) = hub.claim(S1, true, Some(REPO)).unwrap();
    assert!(!hub.release(S1, old), "the displaced socket freed nothing");
    assert!(hub.is_live(S1));
    assert!(hub.release(S1, new), "the holder's exit does free it");
    assert!(!hub.is_live(S1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_inside_the_grace_keeps_its_mail_and_one_past_it_is_drained() {
    let h = start().await;
    join_and_leave(&h, S1).await;
    send(&h, S1, "unread").await;

    assert!(sweep_drains(&h.state, later(Duration::from_secs(10 * 60)), GRACE).is_empty(), "inside the grace");
    assert_eq!(h.store().mailbox_of(S1).unwrap(), S1);

    let done = sweep_drains(&h.state, later(Duration::from_secs(31 * 60)), GRACE);
    assert_eq!(done, vec![S1.to_string()]);
    assert_eq!(h.store().mailbox_of(S1).unwrap(), REPO);
    let (unread, _) = h.client().read_unread(REPO, 10).unwrap();
    assert_eq!(unread.len(), 1);
    assert_eq!(unread[0].subject, "unread");
    assert_eq!(unread[0].drained_from.as_deref(), Some(S1));
    assert!(unread[0].original_id.is_some());
    assert!(sweep_drains(&h.state, later(Duration::from_secs(90 * 60)), GRACE).is_empty(), "drained once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_copies_are_pushed_to_a_live_member_of_the_repo_naming_the_repo_mailbox() {
    let h = start().await;
    join_and_leave(&h, S1).await;
    send(&h, S1, "for the gone one").await;
    let mut s2 = connect(&h, S2, Some(REPO)).await;
    assert!(next_text(&mut s2, QUIET).await.is_none(), "nothing for S2 yet");

    sweep_drains(&h.state, later(Duration::from_secs(31 * 60)), GRACE);

    let got = next_text(&mut s2, WAIT).await.expect("the live member was not pushed the copy");
    assert_eq!(got["subject"], "for the gone one");
    assert_eq!(got["mailbox"], REPO);
    assert_eq!(got["drained_from"], S1);
    assert!(got["original_id"].is_string());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_per_machine_feed_hears_of_the_copies() {
    let h = start().await;
    join_and_leave(&h, S1).await;
    send(&h, S1, "wake the repo").await;
    let (_id, mut rx) = h.state.hub.add_feed("machine-a", &["fyi".to_string()]);
    sweep_drains(&h.state, later(Duration::from_secs(31 * 60)), GRACE);
    let line = tokio::time::timeout(WAIT, rx.recv()).await.expect("no feed line").unwrap();
    assert_eq!(line["address"], REPO);
    assert_eq!(line["kind"], "fyi");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_returning_after_a_drain_is_sent_one_drained_notice_and_the_copies_stay() {
    let h = start().await;
    join_and_leave(&h, S1).await;
    send(&h, S1, "while away").await;
    sweep_drains(&h.state, later(Duration::from_secs(31 * 60)), GRACE);

    let mut back = connect(&h, S1, Some(REPO)).await;

    let notice = next_text(&mut back, WAIT).await.expect("no drained notice on return");
    assert_eq!(notice["kind"], "drained");
    assert_eq!(notice["from"], DRAIN_FROM);
    assert_eq!(notice["to"], S1);
    assert!(notice["body"].as_str().unwrap().contains("subject: while away | unread"), "{notice}");
    // The repo mailbox's own backlog follows, and nothing else: the notice was not delivered twice.
    let next = next_text(&mut back, WAIT).await.expect("the repo backlog was not replayed");
    assert_eq!(next["mailbox"], REPO);
    assert_eq!(next["subject"], "while away");
    assert!(next_text(&mut back, QUIET).await.is_none(), "a third frame");
    assert_eq!(h.store().mailbox_of(S1).unwrap(), S1, "the name is its own again");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_that_comes_back_inside_the_grace_is_sent_nothing() {
    let h = start().await;
    join_and_leave(&h, S1).await;
    send(&h, S1, "held for it").await;
    sweep_drains(&h.state, later(Duration::from_secs(5 * 60)), GRACE);

    let mut back = connect(&h, S1, Some(REPO)).await;

    let only = next_text(&mut back, WAIT).await.expect("its own mail");
    assert_eq!(only["subject"], "held for it");
    assert_eq!(only["mailbox"], S1);
    assert!(next_text(&mut back, QUIET).await.is_none(), "a notice for a drain that never happened");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_drained_with_nothing_unread_is_sent_no_notice_on_return() {
    let h = start().await;
    join_and_leave(&h, S1).await;
    sweep_drains(&h.state, later(Duration::from_secs(31 * 60)), GRACE);
    let mut back = connect(&h, S1, Some(REPO)).await;
    assert!(next_text(&mut back, QUIET).await.is_none());
    assert_eq!(h.store().mailbox_of(S1).unwrap(), S1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ack_with_by_on_the_repo_mailbox_marks_the_copy_and_the_notice_says_who() {
    let h = start().await;
    join_and_leave(&h, S1).await;
    send(&h, S1, "handled elsewhere").await;
    sweep_drains(&h.state, later(Duration::from_secs(31 * 60)), GRACE);
    let (unread, _) = h.client().read_unread(REPO, 10).unwrap();
    let copy = unread[0].id.clone();

    let (url, body) = (
        format!("{}/ack", h.base),
        serde_json::json!({"addr": REPO, "up_to_id": copy, "by": S2}),
    );
    blocking(move || {
        ureq::post(&url).set("Authorization", &format!("Bearer {TOKEN}")).send_json(body).unwrap();
    })
    .await;

    let mut back = connect(&h, S1, Some(REPO)).await;
    let notice = next_text(&mut back, WAIT).await.expect("no notice");
    assert!(notice["body"].as_str().unwrap().contains(&format!("| handled by {S2} at ")), "{notice}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drained_original_is_found_by_withdraw_status_and_read_drained_over_http() {
    let h = start().await;
    join_and_leave(&h, S1).await;
    let original = send(&h, S1, "mine").await;
    sweep_drains(&h.state, later(Duration::from_secs(31 * 60)), GRACE);

    let c = h.client();
    let o = original.clone();
    let state = blocking(move || c.status(SENDER, &o).unwrap()).await;
    assert_eq!(state["state"], "unread", "{state}");

    let c = h.client();
    let listed = blocking(move || c.read_drained(S1, 20).unwrap()).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].original_id.as_deref(), Some(original.as_str()));

    let c = h.client();
    let o = original.clone();
    blocking(move || c.withdraw(SENDER, &o).unwrap()).await;
    assert!(h.client().read_unread(REPO, 10).unwrap().0.is_empty(), "the copy was withdrawn");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_broker_drain_address_cannot_be_sent_as_on_any_route() {
    let h = start().await;
    let post = |path: &'static str, body: serde_json::Value| {
        let url = format!("{}{path}", h.base);
        move || {
            match ureq::post(&url).set("Authorization", &format!("Bearer {TOKEN}")).send_json(body) {
                Ok(r) => r.status(),
                Err(ureq::Error::Status(code, _)) => code,
                Err(e) => panic!("{e}"),
            }
        }
    };
    let msg = serde_json::json!({"from": DRAIN_FROM, "to": S1, "kind": "fyi", "subject": "forged", "body": ""});
    assert_eq!(blocking(post("/send", msg.clone())).await, 403, "/send");
    let mut rep = msg.clone();
    rep["replaces"] = serde_json::json!("20260101T000000000-000000001");
    assert_eq!(blocking(post("/replace", rep)).await, 403, "/replace");
    let mut timer = msg.clone();
    timer["in_secs"] = serde_json::json!(60);
    assert_eq!(blocking(post("/timer", timer)).await, 403, "/timer");
    let kind = serde_json::json!({"from": SENDER, "to": S1, "kind": "drained", "subject": "forged", "body": ""});
    assert_eq!(blocking(post("/send", kind)).await, 400, "the kind is the broker's too");
    assert!(h.client().read_unread(S1, 10).unwrap().0.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_broker_keeps_the_clock_and_starts_one_for_a_socket_that_died_with_it() {
    let dir = scratch("restart");
    let first = start_in(&dir).await;
    let c = first.client();
    blocking(move || {
        for (i, a) in [REPO, S1, S2, SENDER].iter().enumerate() {
            c.register(a, &format!("s{i}"), "machine-a", "repo", "/x", i as i64).unwrap();
        }
    })
    .await;
    join_and_leave(&first, S1).await;
    // S1 left an hour ago by the broker's wall clock: a stamp on disk, long past the grace.
    first.store().note_disconnect(S1, OffsetDateTime::now_utc() - time::Duration::hours(1)).unwrap();
    let _held = connect(&first, S2, Some(REPO)).await; // S2: live when the broker "dies"
    until("S2 drainable", || first.store().is_drainable(S2).unwrap()).await;
    send(&first, S1, "for one").await;
    send(&first, S2, "for two").await;
    let stamped = first.store().disconnected_at(S1).unwrap().unwrap();

    let second = start_in(&dir).await; // same database, an empty hub
    assert_eq!(second.store().disconnected_at(S1).unwrap(), Some(stamped), "the clock is wall time in the store");
    assert_eq!(second.store().disconnected_at(S2).unwrap(), None, "no stamp yet: it never released");

    // Just short of one grace after the restart: S1 is long past, and S2's clock is only started by
    // this very sweep, so it is not due.
    let t = later(GRACE - Duration::from_secs(60));
    let done = sweep_drains(&second.state, t, GRACE);
    assert_eq!(done, vec![S1.to_string()], "S2's clock started at the first sweep");
    assert!(second.store().disconnected_at(S2).unwrap().is_some());
    let done = sweep_drains(&second.state, t + time::Duration::minutes(31), GRACE);
    assert_eq!(done, vec![S2.to_string()]);
    let _ = std::fs::remove_dir_all(&first.dir);
}

#[test]
fn a_duration_is_a_number_and_a_unit() {
    assert_eq!(parse_duration("30m").unwrap(), Duration::from_secs(1800));
    assert_eq!(parse_duration("90s").unwrap(), Duration::from_secs(90));
    assert_eq!(parse_duration("2h").unwrap(), Duration::from_secs(7200));
    assert_eq!(parse_duration("1500ms").unwrap(), Duration::from_millis(1500));
    for bad in ["", "30", "m", "-5m", "1.5h", "5 minutes", "0s"] {
        assert!(parse_duration(bad).is_err(), "{bad:?} was accepted");
    }
}

/// A database in which S1 left an hour ago with one unread message, and the repo exists.
fn seed_gone_session(db: &std::path::Path) {

    let s = Store::open(db.to_str().unwrap()).unwrap();
    for a in [REPO, S1, SENDER] {
        s.register(&agent_msg_bus::store::Registration {
            addr: a.into(),
            session_id: "s".into(),
            machine: "machine-a".into(),
            repo: "repo".into(),
            cwd: "/w".into(),
            pid: 1,
            version: "t".into(),
        })
        .unwrap();
    }
    s.note_subscription(S1, Some(REPO)).unwrap();
    s.note_disconnect(S1, OffsetDateTime::now_utc() - time::Duration::hours(1)).unwrap();
    s.send(&agent_msg_bus::store::NewMessage {
        from: SENDER.into(),
        to: S1.into(),
        kind: "fyi".into(),
        subject: "left behind".into(),
        body: String::new(),
        reply_to: String::new(),
    })
    .unwrap();
}

/// Runs the real `serve` WITHOUT `--drain-after` for a few seconds and reports whether anything
/// was drained in that time. The broker is shown to be up and answering throughout, so silence
/// is not a dead broker. `None` when it lost its port to another test's broker.
fn serve_without_flag_for_a_while(db: &std::path::Path, tokens: &std::path::Path) -> Option<bool> {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut broker = std::process::Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"))
        .args(["serve", "--listen", &format!("127.0.0.1:{port}"), "--db", db.to_str().unwrap()])
        .args(["--tokens", tokens.to_str().unwrap()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let c = Client::new(&format!("http://127.0.0.1:{port}"), TOKEN);
    let until = std::time::Instant::now() + Duration::from_secs(4);
    let (mut answered, mut drained, mut lost_port) = (false, false, false);
    while std::time::Instant::now() < until {
        lost_port = broker.try_wait().unwrap().is_some();
        if lost_port {
            break;
        }
        if let (Ok((repo, _)), Ok((own, _))) = (c.read_unread(REPO, 10), c.read_unread(S1, 10)) {
            answered = true;
            drained |= !repo.is_empty() || own.len() != 1;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    let _ = broker.kill();
    let _ = broker.wait();
    if lost_port {
        return None;
    }
    assert!(answered, "the broker never answered, so its silence proves nothing");
    Some(drained)
}

/// Off by default: with no `--drain-after`, a session address an hour past any grace is left alone.
#[tokio::test(flavor = "multi_thread")]
async fn the_real_serve_without_the_flag_never_drains() {
    let dir = scratch("serve-off");
    let db = dir.join("bus.db");
    seed_gone_session(&db);
    let tokens = dir.join("tokens.json");
    let drained = blocking(move || {
        for _attempt in 0..5 {
            if let Some(d) = serve_without_flag_for_a_while(&db, &tokens) {
                return d;
            }
        }
        panic!("serve lost its port five times running");
    })
    .await;
    assert!(!drained, "a broker started without --drain-after drained a session");
}

/// Runs the real `serve --drain-after 1s` on `db` and polls the repo mailbox until a copy shows up.
/// `None` when the broker lost its port to another test's and exited: the caller tries a new one.
fn serve_once_and_read_repo(db: &std::path::Path, tokens: &std::path::Path) -> Option<Vec<agent_msg_bus::store::Message>> {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut broker = std::process::Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"))
        .args(["serve", "--listen", &format!("127.0.0.1:{port}"), "--db", db.to_str().unwrap()])
        .args(["--tokens", tokens.to_str().unwrap(), "--drain-after", "1s"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let c = Client::new(&format!("http://127.0.0.1:{port}"), TOKEN);
    let until = std::time::Instant::now() + Duration::from_secs(30);
    let mut found = Vec::new();
    let mut lost_port = false;
    while found.is_empty() && std::time::Instant::now() < until {
        lost_port = broker.try_wait().unwrap().is_some();
        if lost_port {
            break;
        }
        if let Ok((g, _)) = c.read_unread(REPO, 10) {
            found = g;
        }
        if found.is_empty() {
            std::thread::sleep(Duration::from_millis(200));
        }
    }
    let still_ours = broker.try_wait().unwrap().is_none();
    let _ = broker.kill();
    let _ = broker.wait();
    if lost_port {
        return None;
    }
    assert!(still_ours, "the answer must have come from this test's own broker");
    Some(found)
}

/// `serve` itself must run the drain: a test that calls the sweep by hand proves nothing about the
/// binary that is deployed. The disconnect is written into the database before the broker starts,
/// so this also shows the clock is read from the store.
#[tokio::test(flavor = "multi_thread")]
async fn the_real_serve_drains_with_the_flag_using_a_clock_from_before_it_started() {
    let dir = scratch("serve");
    let db = dir.join("bus.db");
    seed_gone_session(&db);
    let tokens = dir.join("tokens.json");
    let copies = blocking(move || {
        for _attempt in 0..5 {
            if let Some(found) = serve_once_and_read_repo(&db, &tokens) {
                return found;
            }
        }
        panic!("serve lost its port five times running");
    })
    .await;
    assert_eq!(copies.len(), 1, "{copies:?}");
    assert_eq!(copies[0].subject, "left behind");
    assert_eq!(copies[0].drained_from.as_deref(), Some(S1));
}

// ---- a session that only polls drains too --------------------------------------------------------
//
// A session address that never holds a `/sub` (the default: sessions do not arm a watch) has no
// socket to close, so its clock runs from its last activity of any kind: register, read, ack, or a
// socket closing, whichever is latest. A live socket holds it open. Registering with the repo's name
// is what makes the address drainable, because that is how the hook says which repo it belongs to.

/// `start()` registers S1 with the repo name `repo`, as the hook does. Nothing subscribed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_address_registered_with_its_repo_is_drainable_without_ever_subscribing() {
    let h = start_with_repo().await;
    assert!(h.store().is_drainable(S1).unwrap(), "registered with its repo, never subscribed");
    assert!(h.store().disconnected_at(S1).unwrap().is_some(), "its clock runs from the register");
    for not in [REPO, SENDER] {
        assert!(!h.store().is_drainable(not).unwrap(), "{not} is not a session address");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_registration_with_no_repo_or_another_repos_name_makes_nothing_drainable() {
    let h = start_in(&scratch("noreg")).await;
    let c = h.client();
    blocking(move || {
        c.register(S1, "s", "machine-a", "", "/x", 1).unwrap(); // an older client: no repo
        c.register(S2, "s", "machine-a", "elsewhere", "/x", 1).unwrap(); // names a different repo
        c.register("machine-a/repo.review", "s", "machine-a", "repo", "/x", 1).unwrap(); // a pin
    })
    .await;
    for a in [S1, S2, "machine-a/repo.review"] {
        assert!(!h.store().is_drainable(a).unwrap(), "{a} became drainable");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_registered_only_session_that_reads_and_goes_quiet_past_the_grace_is_drained() {
    let h = start_with_repo().await;
    send(&h, S1, "unread").await;
    let c = h.client();
    blocking(move || c.read_unread(S1, 10).unwrap()).await; // its last act, and it never acks

    assert!(sweep_drains(&h.state, later(Duration::from_secs(10 * 60)), GRACE).is_empty(), "inside the grace");
    let done = sweep_drains(&h.state, later(Duration::from_secs(31 * 60)), GRACE);
    assert!(done.contains(&S1.to_string()), "{done:?}");
    assert_eq!(h.store().mailbox_of(S1).unwrap(), REPO);
    let (unread, _) = h.client().read_unread(REPO, 10).unwrap();
    assert_eq!(unread.iter().filter(|m| m.drained_from.as_deref() == Some(S1)).count(), 1);
}

/// Each read moves the clock to now, so a session that keeps reading is never drained out from under
/// itself. The stamp is put back an hour first, so a read that did not refresh it would show.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reading_acking_and_registering_each_restart_the_clock() {
    let h = start_with_repo().await;
    let long_ago = OffsetDateTime::now_utc() - time::Duration::hours(1);
    for step in ["read", "read --unread", "ack", "register"] {
        h.store().note_disconnect(S1, long_ago).unwrap();
        let c = h.client();
        let id = send(&h, S1, "m").await;
        match step {
            "read" => drop(blocking(move || c.read(S1, None, 5).unwrap()).await),
            "read --unread" => drop(blocking(move || c.read_unread(S1, 5).unwrap()).await),
            "ack" => blocking(move || c.ack(S1, &id).unwrap()).await,
            _ => blocking(move || c.register(S1, "s", "machine-a", "repo", "/x", 1).unwrap()).await,
        }
        let stamp = h.store().disconnected_at(S1).unwrap().expect("a clock");
        assert!(stamp > agent_msg_bus::store::ts_of(long_ago), "{step} did not restart the clock: {stamp}");
        assert!(
            sweep_drains(&h.state, later(Duration::from_secs(10 * 60)), GRACE).is_empty(),
            "{step}: drained inside the grace"
        );
    }
}

/// A live socket holds the address open: activity on it starts no clock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_socket_holds_the_session_open_whatever_else_it_does() {
    let h = start_with_repo().await;
    let _s = connect(&h, S1, Some(REPO)).await;
    until("S1 to be connected", || h.store().disconnected_at(S1).unwrap().is_none()).await;
    let c = h.client();
    blocking(move || {
        c.read_unread(S1, 5).unwrap();
        c.read(S1, None, 5).unwrap();
    })
    .await;
    assert_eq!(h.store().disconnected_at(S1).unwrap(), None, "activity on a live address stamped a clock");
    let done = sweep_drains(&h.state, later(Duration::from_secs(90 * 60)), GRACE);
    assert!(!done.contains(&S1.to_string()), "a live session was drained: {done:?}");
}

/// A returning read-only session registers again: it takes its name back, as a subscribing one does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_registered_only_session_returning_after_a_drain_takes_its_name_back() {
    let h = start_with_repo().await;
    send(&h, S1, "while away").await;
    sweep_drains(&h.state, later(Duration::from_secs(31 * 60)), GRACE);
    assert_eq!(h.store().mailbox_of(S1).unwrap(), REPO);
    let c = h.client();
    blocking(move || c.register(S1, "s", "machine-a", "repo", "/x", 1).unwrap()).await;
    assert_eq!(h.store().mailbox_of(S1).unwrap(), S1, "the alias outlived the session's return");
    let (unread, _) = h.client().read_unread(S1, 10).unwrap();
    assert!(unread.iter().any(|m| m.kind == "drained"), "no drained notice: {unread:?}");
}
