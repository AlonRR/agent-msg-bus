//! The local outbox: a `send` the broker could not take is saved on this machine and delivered later.
//!
//! The real binary is run as a session runs it, with its own home folder, against a real broker over
//! a real socket. `Front` sits in front of that broker's routes so a test can make it stall after
//! storing, answer 503, or answer as a broker that predates repeat keys. Nothing here touches this
//! machine's own config, broker or relay.

mod common;

use agent_msg_bus::client::Client;
use agent_msg_bus::hub::{Auth, Hub};
use agent_msg_bus::server::{app, AppState};
use agent_msg_bus::store::{Message, Store};
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU16, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "outbox-test-token"; // secret-gate: allow (a test fixture)
const FROM: &str = "machine-a/sender";
const TO: &str = "machine-a/reader";
/// Every request's deadline in these tests, in place of the real 30 s.
const TIMEOUT_MS: u64 = 2000;
static N: AtomicU32 = AtomicU32::new(0);

const NORMAL: u16 = 0;
/// `/send` is carried out and the answer then never comes.
const STORE_THEN_STALL: u16 = 1;
/// `/send` is carried out and the answer is a gateway's 504.
const STORE_THEN_504: u16 = 2;
/// A mode that is an HTTP status: `/send` answers it and stores nothing.
const UNAVAILABLE: u16 = 503;
/// `/send`'s answer says nothing about the key, as from a broker that ignores keys.
const NO_KEYS: u16 = 3;
/// `/send` is carried out and the connection breaks in the middle of the answer.
const STORE_THEN_CUT: u16 = 4;

struct Rig {
    dir: PathBuf,
    home: PathBuf,
    state: AppState,
    mode: Arc<AtomicU16>,
}

fn rig() -> Rig {
    let n = N.fetch_add(1, Ordering::SeqCst);
    let dir = common::scratch(&format!("amb-outbox-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir);
    let home = dir.join("home");
    std::fs::create_dir_all(home.join(".agent-msg-bus")).unwrap();
    std::fs::write(
        home.join(".agent-msg-bus").join("config.json"),
        r#"{"url":"http://127.0.0.1:1","machine":"machine-a","token":""}"#,
    )
    .unwrap();
    std::fs::write(dir.join("tokens.json"), format!(r#"{{"machine-a":"{TOKEN}"}}"#)).unwrap();
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(Auth::from_file(dir.join("tokens.json").to_str().unwrap()).unwrap()),
    };
    Rig { dir, home, state, mode: Arc::new(AtomicU16::new(NORMAL)) }
}

async fn front(mode: Arc<AtomicU16>, req: Request, next: Next) -> Response {
    let send = req.uri().path() == "/send";
    match mode.load(Ordering::SeqCst) {
        s if send && s >= 400 => (StatusCode::from_u16(s).unwrap(), "from the front").into_response(),
        STORE_THEN_504 if send => {
            let _stored = next.run(req).await;
            StatusCode::GATEWAY_TIMEOUT.into_response()
        }
        STORE_THEN_STALL if send => {
            let _stored = next.run(req).await;
            std::future::pending().await
        }
        STORE_THEN_CUT if send => {
            let _stored = next.run(req).await;
            let cut = futures_util::stream::iter([
                Ok(axum::body::Bytes::from_static(b"{\"id\":")),
                Err(std::io::Error::other("cut")),
            ]);
            Response::new(axum::body::Body::from_stream(cut))
        }
        NO_KEYS if send => {
            let r = next.run(req).await;
            let bytes = axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap();
            let mut v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            v.as_object_mut().unwrap().remove("key");
            v.as_object_mut().unwrap().remove("repeat");
            axum::Json(v).into_response()
        }
        _ => next.run(req).await,
    }
}

/// A port nothing listens on, for now. `serve` takes it later, which is the broker coming back.
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn url(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}

async fn serve(r: &Rig, port: u16) -> String {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    let mode = r.mode.clone();
    let app = app(r.state.clone()).layer(axum::middleware::from_fn(move |req, next| front(mode.clone(), req, next)));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url(port)
}

/// A broker that takes the connection and never answers. Returns its port and when each connection
/// arrived: each is one request, and so one deadline spent.
fn stalled() -> (u16, Arc<Mutex<Vec<Instant>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let arrived = Arc::new(Mutex::new(Vec::new()));
    let a = arrived.clone();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for s in listener.incoming() {
            a.lock().unwrap().push(Instant::now());
            held.push(s);
        }
    });
    (port, arrived)
}

fn command(home: &Path, base: &str, args: &[&str]) -> Command {
    command_as(home, base, TOKEN, args)
}

fn command_as(home: &Path, base: &str, token: &str, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"));
    c.args(["--url", base, "--token", token])
        .args(args)
        .env("USERPROFILE", home)
        .env("HOME", home)
        .env("AMB_SEND_TIMEOUT_MS", TIMEOUT_MS.to_string())
        .env_remove("AMB_URL")
        .env_remove("AMB_TOKEN")
        .env_remove("AMB_CA_FILE")
        .env_remove("AMB_SIGN_KEY")
        .env_remove("AMB_ADDRESS")
        .env_remove("CLAUDE_CODE_SESSION_ID");
    c
}

async fn run(mut c: Command) -> Output {
    tokio::task::spawn_blocking(move || c.output().unwrap()).await.unwrap()
}

async fn cli(r: &Rig, base: &str, args: &[&str]) -> Output {
    run(command(&r.home, base, args)).await
}

async fn send(r: &Rig, base: &str, subject: &str, extra: &[&str]) -> Output {
    let mut args = vec!["send", "--from", FROM, "--to", TO, "--subject", subject, "--body", "the body"];
    args.extend_from_slice(extra);
    cli(r, base, &args).await
}

fn out(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn err(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).to_string()
}

#[track_caller]
fn assert_held(o: &Output) {
    assert_eq!(o.status.code(), Some(0), "{}", err(o));
    assert!(out(o).starts_with("held-"), "stdout: `{}` stderr: {}", out(o), err(o));
    assert!(err(o).contains("saved, not delivered"), "{}", err(o));
}

fn outbox(r: &Rig) -> PathBuf {
    r.home.join(".agent-msg-bus").join("outbox")
}

/// The message files in `dir`, oldest name first.
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .map(|d| d.filter_map(|e| e.ok()).map(|e| e.path()).filter(|p| p.extension().is_some_and(|x| x == "json")).collect())
        .unwrap_or_default();
    v.sort();
    v
}

/// The unread mail in `addr`'s mailbox, read from the broker's own store, so it works whatever `front` does.
fn mail(r: &Rig, addr: &str) -> Vec<Message> {
    let mut v = r.state.store.lock().unwrap().pending_for(addr).unwrap();
    v.sort_by(|a, b| a.id.cmp(&b.id));
    v
}

fn subjects(r: &Rig, addr: &str) -> Vec<String> {
    mail(r, addr).into_iter().map(|m| m.subject).collect()
}

// ---- holding ----

#[tokio::test(flavor = "multi_thread")]
async fn a_send_to_a_closed_port_is_held_with_exit_0() {
    let r = rig();
    let o = send(&r, &url(free_port()), "one", &[]).await;
    assert_held(&o);
    assert_eq!(files(&outbox(&r)).len(), 1);
    let saved = std::fs::read_to_string(&files(&outbox(&r))[0]).unwrap();
    assert!(!saved.contains(TOKEN), "the token was written to disk");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_to_a_stalled_broker_is_held_after_one_timeout_not_two() {
    let r = rig();
    let (port, arrived) = stalled();
    let base = url(port);
    let t0 = Instant::now();
    let o = send(&r, &base, "one", &[]).await;
    assert!(t0.elapsed() >= Duration::from_millis(TIMEOUT_MS), "{:?}", t0.elapsed());
    assert_held(&o);
    // One request, so one deadline: counted at the broker's end, because how long a fresh binary
    // takes to start on a busy machine says nothing about it.
    assert_eq!(arrived.lock().unwrap().len(), 1, "more than one timeout was spent");
    // With mail already held, the next send spends its one timeout on that and sends nothing after it.
    assert_held(&send(&r, &base, "two", &[]).await);
    assert_eq!(arrived.lock().unwrap().len(), 2, "more than one timeout was spent");
    assert_eq!(files(&outbox(&r)).len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn no_hold_fails_with_exit_1_and_saves_nothing() {
    let r = rig();
    let o = send(&r, &url(free_port()), "one", &["--no-hold"]).await;
    assert_eq!(o.status.code(), Some(1), "{}", err(&o));
    assert_eq!(out(&o), "");
    assert!(!outbox(&r).exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_that_works_leaves_no_outbox_behind() {
    let r = rig();
    let base = serve(&r, free_port()).await;
    let o = send(&r, &base, "one", &[]).await;
    assert!(o.status.success(), "{}", err(&o));
    assert!(!out(&o).starts_with("held-"));
    assert!(!outbox(&r).exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_500_or_a_429_is_a_failure_and_is_not_held() {
    let r = rig();
    let base = serve(&r, free_port()).await;
    for status in [500, 429] {
        r.mode.store(status, Ordering::SeqCst);
        let o = send(&r, &base, "one", &[]).await;
        assert_eq!(o.status.code(), Some(1), "{status}: {}", err(&o));
        assert!(err(&o).contains(&status.to_string()), "{}", err(&o));
        assert!(files(&outbox(&r)).is_empty(), "{status}");
    }
}

/// A front that says the broker behind it is not answering.
#[tokio::test(flavor = "multi_thread")]
async fn a_gateways_502_503_or_504_is_held() {
    let r = rig();
    let base = serve(&r, free_port()).await;
    for status in [502, 503, 504] {
        r.mode.store(status, Ordering::SeqCst);
        assert_held(&send(&r, &base, &status.to_string(), &[]).await);
    }
    r.mode.store(NORMAL, Ordering::SeqCst);
    assert!(send(&r, &base, "after", &[]).await.status.success());
    assert_eq!(subjects(&r, TO), ["502", "503", "504", "after"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_stored_before_the_gateway_gave_up_arrives_once() {
    let r = rig();
    let base = serve(&r, free_port()).await;
    r.mode.store(STORE_THEN_504, Ordering::SeqCst);
    assert_held(&send(&r, &base, "one", &[]).await);
    r.mode.store(NORMAL, Ordering::SeqCst);
    assert!(send(&r, &base, "two", &[]).await.status.success());
    assert_eq!(subjects(&r, TO), ["one", "two"]);
    assert!(files(&outbox(&r)).is_empty() && files(&outbox(&r).join("refused")).is_empty());
}

/// A 401 is about the token and not the message: nothing held is lost to it, and a new send says so
/// instead of queueing behind for ever with exit 0.
#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_token_keeps_held_mail_and_fails_the_new_send() {
    let r = rig();
    let port = free_port();
    assert_held(&send(&r, &url(port), "one", &[]).await);
    let base = serve(&r, port).await;
    let args = ["send", "--from", FROM, "--to", TO, "--subject", "two"];
    let signed_or_timed = ["send", "--from", FROM, "--to", TO, "--subject", "three", "--no-hold"];
    for args in [&args[..], &signed_or_timed[..]] {
        let o = run(command_as(&r.home, &base, "not-the-token", args)).await;
        assert_eq!(o.status.code(), Some(1), "{}", err(&o));
        assert_eq!(out(&o), "", "{}", err(&o));
        assert!(err(&o).contains("HTTP 401"), "{}", err(&o));
    }
    assert_eq!(files(&outbox(&r)).len(), 1, "kept, and the new one not held");
    assert!(files(&outbox(&r).join("refused")).is_empty());
    assert!(subjects(&r, FROM).is_empty(), "no notice");
    assert!(send(&r, &base, "four", &[]).await.status.success());
    assert_eq!(subjects(&r, TO), ["one", "four"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_file_is_listed_and_can_be_dropped() {
    let r = rig();
    let port = free_port();
    assert_held(&send(&r, &url(port), "good", &[]).await);
    std::fs::write(outbox(&r).join("000-broken.json"), "{ not json").unwrap();
    let base = serve(&r, port).await;
    assert!(send(&r, &base, "new", &[]).await.status.success());
    assert_eq!(subjects(&r, TO), ["good", "new"], "delivery goes past it");
    let listed = out(&cli(&r, &base, &["outbox"]).await);
    assert!(listed.contains("unreadable") && listed.contains("000-broken.json"), "{listed}");
    assert!(listed.contains("key must be a string"), "the reason: {listed}");
    let o = cli(&r, &base, &["outbox", "drop", "000-broken.json"]).await;
    assert!(o.status.success(), "{}", err(&o));
    assert!(out(&cli(&r, &base, &["outbox"]).await).contains("nothing held"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signed_send_is_not_held_and_says_so() {
    let r = rig();
    let key = r.dir.join("private");
    let made = cli(&r, "http://127.0.0.1:1", &["key", "new", "--out", key.to_str().unwrap()]).await;
    assert!(made.status.success(), "{}", err(&made));
    let base = url(free_port());
    let args = ["--sign-key", key.to_str().unwrap(), "send", "--from", FROM, "--to", TO, "--subject", "s"];
    let o = cli(&r, &base, &args).await;
    assert_eq!(o.status.code(), Some(1), "{}", err(&o));
    assert!(err(&o).contains("signed") && err(&o).contains("never held"), "{}", err(&o));
    assert!(!outbox(&r).exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timer_a_replacement_and_a_reminder_fail_as_before() {
    let r = rig();
    let base = url(free_port());
    for extra in [&["--in", "1h"][..], &["--replaces", "some-id"][..]] {
        let o = send(&r, &base, "one", extra).await;
        assert_eq!(o.status.code(), Some(1), "{extra:?}: {}", err(&o));
    }
    let o = cli(&r, &base, &["remind", FROM, "--in", "1h", "--subject", "s"]).await;
    assert_eq!(o.status.code(), Some(1), "{}", err(&o));
    assert!(!outbox(&r).exists());
}

// ---- delivering ----

#[tokio::test(flavor = "multi_thread")]
async fn a_later_send_delivers_held_mail_first_in_the_order_written() {
    let r = rig();
    let port = free_port();
    for s in ["one", "two", "three"] {
        assert_held(&send(&r, &url(port), s, &[]).await);
    }
    let base = serve(&r, port).await;
    let o = send(&r, &base, "four", &[]).await;
    assert!(o.status.success() && !out(&o).starts_with("held-"), "{}", err(&o));
    assert_eq!(subjects(&r, TO), ["one", "two", "three", "four"]);
    let got = mail(&r, TO);
    let last = got[0].body.lines().last().unwrap();
    assert!(got[0].body.starts_with("the body\n"), "{}", got[0].body);
    assert!(last.contains("Written at ") && last.contains("UTC") && last.contains("bus was down"), "{last}");
    assert_eq!(got[3].body, "the body", "a message that was not held has nothing added");
    assert!(files(&outbox(&r)).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_send_is_held_behind_mail_that_cannot_be_delivered_yet() {
    let r = rig();
    let port = free_port();
    assert_held(&send(&r, &url(port), "one", &[]).await);
    let base = serve(&r, port).await;
    r.mode.store(UNAVAILABLE, Ordering::SeqCst);
    let o = send(&r, &base, "two", &[]).await;
    assert_held(&o);
    assert_eq!(files(&outbox(&r)).len(), 2, "a 503 keeps what is held");
    assert!(files(&outbox(&r).join("refused")).is_empty());
    // Neither a signed send nor --no-hold may go round them.
    let o = send(&r, &base, "three", &["--no-hold"]).await;
    assert_eq!(o.status.code(), Some(1), "{}", err(&o));
    r.mode.store(NORMAL, Ordering::SeqCst);
    assert!(send(&r, &base, "four", &[]).await.status.success());
    assert_eq!(subjects(&r, TO), ["one", "two", "four"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timed_out_send_that_was_stored_is_not_delivered_twice() {
    let r = rig();
    let port = free_port();
    let base = serve(&r, port).await;
    r.mode.store(STORE_THEN_STALL, Ordering::SeqCst);
    assert_held(&send(&r, &base, "one", &[]).await);
    assert_eq!(subjects(&r, TO), ["one"], "the first attempt was stored");
    r.mode.store(NORMAL, Ordering::SeqCst);
    let o = send(&r, &base, "two", &[]).await;
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(subjects(&r, TO), ["one", "two"]);
    assert!(files(&outbox(&r)).is_empty());
    assert!(files(&outbox(&r).join("refused")).is_empty(), "a conflict on our own key is a delivery");
    assert!(subjects(&r, FROM).is_empty(), "and nobody is told it was refused");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_users_own_key_keeps_the_content_identical() {
    let r = rig();
    let base = serve(&r, free_port()).await;
    r.mode.store(STORE_THEN_STALL, Ordering::SeqCst);
    let o = send(&r, &base, "one", &["--key", "mine"]).await;
    assert_held(&o);
    assert_eq!(out(&o), "held-mine");
    r.mode.store(NORMAL, Ordering::SeqCst);
    assert!(send(&r, &base, "two", &[]).await.status.success());
    let got = mail(&r, TO);
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(got[0].body, "the body");
    assert!(files(&outbox(&r)).is_empty() && files(&outbox(&r).join("refused")).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_held_message_is_set_aside_and_the_sender_is_told() {
    let r = rig();
    let port = free_port();
    let o = cli(&r, &url(port), &["send", "--from", FROM, "--to", "group/nobody", "--subject", "to nobody"]).await;
    assert_held(&o);
    assert_held(&send(&r, &url(port), "after it", &[]).await);
    let base = serve(&r, port).await;
    Client::new(&base, TOKEN).register(FROM, "", "machine-a", "", "", 0).unwrap();
    assert!(send(&r, &base, "new", &[]).await.status.success());
    assert_eq!(subjects(&r, TO), ["after it", "new"], "the refusal stops nothing else");
    assert!(files(&outbox(&r)).is_empty());
    assert_eq!(files(&outbox(&r).join("refused")).len(), 1);
    // Really delivered: unread in the sender's own mailbox on a real broker.
    let (unread, _) = Client::new(&base, TOKEN).read_unread(FROM, 10).unwrap();
    assert_eq!(unread.len(), 1, "{unread:?}");
    let m = &unread[0];
    assert_eq!((m.from.as_str(), m.kind.as_str()), (FROM, "fyi"));
    for part in ["to nobody", "group/nobody", "HTTP 400"] {
        assert!(m.body.contains(part), "`{part}` is missing: {}", m.body);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn held_mail_goes_only_to_the_broker_it_was_written_for() {
    let r = rig();
    assert_held(&send(&r, &url(free_port()), "for the first", &[]).await);
    let base = serve(&r, free_port()).await;
    assert!(send(&r, &base, "for this one", &[]).await.status.success());
    assert_eq!(subjects(&r, TO), ["for this one"]);
    assert_eq!(files(&outbox(&r)).len(), 1);
}

struct Kill(Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn relay(r: &Rig, base: &str) -> Kill {
    let listen = format!("127.0.0.1:{}", free_port());
    let mut c = command(&r.home, base, &["relay", "--listen", &listen]);
    c.env("AMB_OUTBOX_EVERY_MS", "200").stdout(Stdio::null()).stderr(Stdio::null());
    Kill(c.spawn().unwrap())
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < end, "never: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_relay_delivers_held_mail_when_the_broker_is_back() {
    let r = rig();
    let port = free_port();
    let _relay = relay(&r, &url(port));
    assert_held(&send(&r, &url(port), "one", &[]).await);
    serve(&r, port).await;
    until("the relay delivers", || subjects(&r, TO) == ["one"] && files(&outbox(&r)).is_empty()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_deliverers_at_once_deliver_each_message_once() {
    let r = rig();
    let port = free_port();
    let want: Vec<String> = (0..8).map(|i| format!("held {i}")).collect();
    for s in &want {
        assert_held(&send(&r, &url(port), s, &[]).await);
    }
    // What a holder that crashed leaves behind: the file, with no lock on it.
    std::fs::write(outbox(&r).join("lock"), "").unwrap();
    let base = serve(&r, port).await;
    let _relays = [relay(&r, &base), relay(&r, &base)];
    let (a, b) = tokio::join!(send(&r, &base, "new a", &[]), send(&r, &base, "new b", &[]));
    assert!(a.status.success() && b.status.success(), "{} {}", err(&a), err(&b));
    until("the outbox empties", || files(&outbox(&r)).is_empty()).await;
    let got = subjects(&r, TO);
    assert_eq!(got.len(), 10, "{got:?}");
    assert_eq!(&got[..8], &want[..], "held mail first, in order: {got:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn while_another_process_holds_the_lock_a_send_queues_behind_and_delivers_nothing() {
    let r = rig();
    let port = free_port();
    assert_held(&send(&r, &url(port), "one", &[]).await);
    let base = serve(&r, port).await;
    let lock = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(outbox(&r).join("lock"))
        .unwrap();
    lock.lock().unwrap();
    assert_held(&send(&r, &base, "two", &[]).await);
    assert!(subjects(&r, TO).is_empty(), "delivered past the lock: {:?}", subjects(&r, TO));
    drop(lock);
    assert!(send(&r, &base, "three", &[]).await.status.success());
    assert_eq!(subjects(&r, TO), ["one", "two", "three"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn amb_no_hold_in_the_environment_is_no_hold() {
    let r = rig();
    let mut c = command(&r.home, &url(free_port()), &["send", "--from", FROM, "--to", TO, "--subject", "s"]);
    c.env("AMB_NO_HOLD", "1");
    let o = run(c).await;
    assert_eq!(o.status.code(), Some(1), "{}", err(&o));
    assert!(!outbox(&r).exists());
}

// ---- a broker that ignores keys ----

#[tokio::test(flavor = "multi_thread")]
async fn a_broker_that_ignores_keys_takes_plain_sends_and_is_not_resent_to_after_a_timeout() {
    let r = rig();
    let base = serve(&r, free_port()).await;
    r.mode.store(NO_KEYS, Ordering::SeqCst);
    let o = send(&r, &base, "one", &[]).await;
    assert!(o.status.success() && !out(&o).is_empty(), "{}", err(&o));
    // Now known to ignore keys: after a timeout a second send could store a second copy.
    r.mode.store(STORE_THEN_STALL, Ordering::SeqCst);
    let o = send(&r, &base, "two", &[]).await;
    assert_eq!(o.status.code(), Some(1), "{}", err(&o));
    assert!(err(&o).contains("repeat key"), "{}", err(&o));
    assert!(files(&outbox(&r)).is_empty());
    // So may one whose answer was cut off.
    r.mode.store(STORE_THEN_CUT, Ordering::SeqCst);
    let o = send(&r, &base, "cut", &[]).await;
    assert_eq!(o.status.code(), Some(1), "{}", err(&o));
    assert!(err(&o).contains("repeat key"), "{}", err(&o));
    assert!(files(&outbox(&r)).is_empty());
    // Or one a gateway gave up on.
    r.mode.store(502, Ordering::SeqCst);
    let o = send(&r, &base, "gateway", &[]).await;
    assert_eq!(o.status.code(), Some(1), "{}", err(&o));
    assert!(err(&o).contains("repeat key"), "{}", err(&o));
    assert!(files(&outbox(&r)).is_empty());
    // A broker that was never reached has stored nothing, so that is still held.
    let other = url(free_port());
    assert_held(&send(&r, &other, "three", &[]).await);
}

// ---- looking and dropping ----

#[tokio::test(flavor = "multi_thread")]
async fn outbox_lists_what_is_held_and_drop_removes_one() {
    let r = rig();
    let base = url(free_port());
    let empty = cli(&r, &base, &["outbox"]).await;
    assert!(empty.status.success() && out(&empty).contains("nothing held"), "{} {}", out(&empty), err(&empty));
    let first = out(&send(&r, &base, "first subject", &[]).await);
    let second = out(&send(&r, &base, "second subject", &[]).await);
    let listed = out(&cli(&r, &base, &["outbox"]).await);
    for part in [first.as_str(), second.as_str(), "first subject", "second subject", TO] {
        assert!(listed.contains(part), "`{part}` is missing: {listed}");
    }
    let o = cli(&r, &base, &["outbox", "drop", &first]).await;
    assert!(o.status.success(), "{}", err(&o));
    let listed = out(&cli(&r, &base, &["outbox"]).await);
    assert!(!listed.contains("first subject") && listed.contains("second subject"), "{listed}");
    let o = cli(&r, &base, &["outbox", "drop", "held-nothing-like-it"]).await;
    assert_eq!(o.status.code(), Some(1), "{}", err(&o));
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn held_files_are_readable_by_the_user_only() {
    use std::os::unix::fs::PermissionsExt;
    let r = rig();
    assert_held(&send(&r, &url(free_port()), "one", &[]).await);
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&outbox(&r)), 0o700);
    assert_eq!(mode(&files(&outbox(&r))[0]), 0o600);
}

// ---- job ----

async fn job(r: &Rig, base: &str, extra: &[&str]) -> Output {
    let mut args = vec!["job", "run", "--to", TO, "--from", FROM];
    args.extend_from_slice(extra);
    args.push("--");
    args.extend_from_slice(if cfg!(windows) {
        &["cmd", "/C", "echo one& exit /b 3"]
    } else {
        &["sh", "-c", "echo one; exit 3"]
    });
    let mut c = command(&r.home, base, &args);
    // Long enough for one retry, a refused connection on Windows taking 2 s of itself.
    c.env("AMB_JOB_RETRY_MS", "6000");
    run(c).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_jobs_match_and_end_messages_are_held_and_delivered_in_order() {
    let r = rig();
    let port = free_port();
    let o = job(&r, &url(port), &["--match", "one", "--every", "1m"]).await;
    assert_eq!(o.status.code(), Some(3), "the command's own code, the report being saved: {}", err(&o));
    assert!(err(&o).contains("trying again"), "the retry comes first: {}", err(&o));
    assert!(err(&o).contains("held-"), "{}", err(&o));
    assert_eq!(files(&outbox(&r)).len(), 2, "{}", err(&o));
    let base = serve(&r, port).await;
    assert!(send(&r, &base, "after the job", &[]).await.status.success());
    let got = subjects(&r, TO);
    assert_eq!(got.len(), 3, "{got:?}");
    assert!(got[0].contains("matched") && got[1].contains("exit"), "{got:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_jobs_timed_out_end_that_was_stored_arrives_once() {
    let r = rig();
    let base = serve(&r, free_port()).await;
    r.mode.store(STORE_THEN_STALL, Ordering::SeqCst);
    let o = job(&r, &base, &[]).await;
    assert_eq!(o.status.code(), Some(3), "{}", err(&o));
    assert_eq!(mail(&r, TO).len(), 1, "every retry carried the same key: {}", err(&o));
}
