//! Session addresses (docs/session-mailboxes.md, increment 3; the 0.5.0 change to how addresses are
//! derived), through the real binary against a real broker.
//!
//! The version gate reads the broker's `/health`, and before the release commit no real build
//! reports 0.5.0, so each rig serves the real broker behind a `/health` of the version the test
//! wants (`common::app_reporting`). What the client does next is the real thing.

mod common;

use agent_msg_bus::client::{urlencode, Client};
use agent_msg_bus::hub::{Auth, Hub};
use agent_msg_bus::server::AppState;
use agent_msg_bus::store::Store;
use futures_util::StreamExt;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_tungstenite::tungstenite;

const TOKEN: &str = "session-address-test-token"; // secret-gate: allow
const SESSION_ID: &str = "0123abcd-0000-0000-0000-000000000000";
const REPO: &str = "machine-a/thing";
const SESSION: &str = "machine-a/thing.0123abcd";
const OTHER: &str = "machine-a/thing.99999999";
const SENDER: &str = "machine-a/sender";
const NEW: &str = "0.5.0";
const OLD: &str = "0.4.43";
const WAIT: Duration = Duration::from_secs(8);
static N: AtomicU32 = AtomicU32::new(0);

struct Rig {
    state: AppState,
    /// The relay the config names, and the queries its stub was asked to `/sub` with.
    relay: String,
    subs: Arc<Mutex<Vec<String>>>,
    base: String,
    home: PathBuf,
    cwd: PathBuf,
}

/// A broker that reports `version`, a scratch home whose config points at it (the relay is the
/// broker's own port: the hook asks it only for `/health`), and a working folder named `thing`.
async fn rig(version: &'static str) -> Rig {
    rig_with_relay(version, None).await
}

/// `rig`, with the config's relay pointed at a stub that answers `/health` with `relay_health`
/// (`None`: the real broker's port, as `rig` always did). The stub also keeps the query of every
/// `/sub` it is asked for, in `subs`, and refuses it, which is enough to see what `watch` asked for.
async fn rig_with_relay(version: &'static str, relay_health: Option<serde_json::Value>) -> Rig {
    let n = N.fetch_add(1, Ordering::SeqCst);
    let dir = common::scratch(&format!("amb-sessaddr-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir); // never inherit an earlier run's files
    let home = dir.join("home");
    let cwd = dir.join("thing");
    std::fs::create_dir_all(home.join(".agent-msg-bus")).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    let tokens = dir.join("tokens.json");
    std::fs::write(&tokens, format!(r#"{{"machine-a":"{TOKEN}"}}"#)).unwrap();
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(Auth::from_file(tokens.to_str().unwrap()).unwrap()),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let served = state.clone();
    tokio::spawn(async move { axum::serve(listener, common::app_reporting(served, version)).await.unwrap() });
    let base = format!("http://127.0.0.1:{port}");
    let mut relay = format!("127.0.0.1:{port}");
    let subs = Arc::new(Mutex::new(Vec::new()));
    if let Some(health) = relay_health {
        let seen = subs.clone();
        let stub = axum::Router::new()
            .route("/health", axum::routing::get(move || async move { axum::Json(health) }))
            .route(
                "/sub",
                axum::routing::get(move |axum::extract::RawQuery(q): axum::extract::RawQuery| async move {
                    seen.lock().unwrap().push(q.unwrap_or_default());
                    axum::http::StatusCode::NOT_FOUND
                }),
            );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        relay = format!("127.0.0.1:{}", l.local_addr().unwrap().port());
        tokio::spawn(async move { axum::serve(l, stub).await.unwrap() });
    }
    let config = serde_json::json!({
        "url": base, "machine": "machine-a", "token": TOKEN, "relay": relay,
    });
    std::fs::write(home.join(".agent-msg-bus").join("config.json"), config.to_string()).unwrap();
    Rig { state, base, home, cwd, relay, subs }
}

fn command(rig: &Rig) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"));
    c.current_dir(&rig.cwd)
        .env("USERPROFILE", &rig.home)
        .env("HOME", &rig.home)
        .env("CLAUDE_CODE_SESSION_ID", SESSION_ID)
        .env_remove("AMB_URL")
        .env_remove("AMB_TOKEN")
        .env_remove("AMB_CA_FILE")
        .env_remove("AMB_ADDRESS")
        // The hook would start a background self-update of whatever is installed on this machine.
        .env("AMB_AUTO_UPDATE", "0");
    c
}

async fn blocking<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    tokio::task::spawn_blocking(f).await.unwrap()
}

async fn session_start(rig: &Rig) -> String {
    let mut c = command(rig);
    let payload = serde_json::json!({"session_id": SESSION_ID, "cwd": rig.cwd}).to_string();
    blocking(move || {
        let mut child =
            c.arg("session-start").stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        child.stdin.take().unwrap().write_all(payload.as_bytes()).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        v["hookSpecificOutput"]["additionalContext"].as_str().unwrap_or_default().to_string()
    })
    .await
}

/// The binary with `args`, as this session would run it: its stdout and success.
async fn run(rig: &Rig, args: &[&str]) -> (bool, String, String) {
    run_as(rig, SESSION_ID, args).await
}

/// `run`, as the session with this id.
async fn run_as(rig: &Rig, session_id: &str, args: &[&str]) -> (bool, String, String) {
    let mut c = command(rig);
    c.env("CLAUDE_CODE_SESSION_ID", session_id);
    c.args(["--url", &rig.base, "--token", TOKEN]).args(args);
    blocking(move || {
        let out = c.output().unwrap();
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    })
    .await
}

async fn json(rig: &Rig, args: &[&str]) -> serde_json::Value {
    let (ok, out, err) = run(rig, args).await;
    assert!(ok, "{out}{err}");
    serde_json::from_str(&out).unwrap_or_else(|e| panic!("not one JSON document ({e}): {out}"))
}

async fn send(rig: &Rig, to: &'static str, subject: &'static str) -> String {
    let c = Client::new(&rig.base, TOKEN);
    blocking(move || c.send(SENDER, to, "fyi", subject, "b", "").unwrap()).await
}

/// One mailbox registered, and nobody else's.
async fn register(rig: &Rig, addr: &'static str) {
    let c = Client::new(&rig.base, TOKEN);
    blocking(move || c.register(addr, "", "machine-a", "thing", "/x", 1).unwrap()).await;
}

/// Both mailboxes registered, as a session that has joined its repo leaves them.
async fn register_both(rig: &Rig) {
    let c = Client::new(&rig.base, TOKEN);
    blocking(move || {
        c.register(REPO, "", "machine-a", "thing", "/x", 1).unwrap();
        c.register(SESSION, SESSION_ID, "machine-a", "thing", "/x", 1).unwrap();
        c.register(SENDER, "", "machine-a", "sender", "/x", 1).unwrap();
    })
    .await;
}

async fn known(rig: &Rig) -> Vec<agent_msg_bus::client::KnownPeer> {
    let c = Client::new(&rig.base, TOKEN);
    blocking(move || c.peers(true).unwrap().known).await
}

fn ids(v: &serde_json::Value) -> Vec<String> {
    v["messages"].as_array().unwrap().iter().map(|m| m["id"].as_str().unwrap().to_string()).collect()
}

// ---- the hook ------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn on_a_broker_that_serves_them_the_hook_registers_the_session_address_with_its_repo() {
    let r = rig(NEW).await;
    let banner = session_start(&r).await;
    assert!(banner.contains(&format!("This session's address is `{SESSION}`")), "{banner}");
    assert!(banner.contains(&format!("watch {SESSION} --member-of {REPO}")), "no member-of in the watch command: {banner}");
    assert!(!banner.contains("--fallback"), "a session address has nothing to fall back from: {banner}");
    assert!(banner.contains(&format!("send --from {SESSION}")), "the send line does not name the session address: {banner}");
    assert!(banner.contains(&format!("ack {SESSION} <last-message-id>")), "{banner}");
    assert!(banner.contains(&format!("remind {SESSION}")), "{banner}");
    // It must not promise what the broker may not do: the drain is off unless asked for, and only a
    // subscribed session has a clock.
    assert!(!banner.contains("nothing is stranded"), "promises the drain unconditionally: {banner}");
    assert!(banner.contains("no later session reads it") && banner.contains("--drain-after"), "{banner}");
    let rows = known(&r).await;
    let row = rows.iter().find(|k| k.addr == SESSION).expect("the session address is not registered");
    assert_eq!(row.repo, "thing", "register sent no repo");
    assert!(!rows.iter().any(|k| k.addr == REPO), "the repo address was registered by a session: {rows:?}");
}

/// Below the gate, today's behaviour: the repo address, the old fallback, nothing about membership.
#[tokio::test(flavor = "multi_thread")]
async fn on_an_older_broker_the_hook_keeps_the_repo_address_and_its_fallback() {
    let r = rig(OLD).await;
    let banner = session_start(&r).await;
    assert!(banner.contains(&format!("This session's address is `{REPO}`")), "{banner}");
    assert!(banner.contains(&format!("watch {REPO} --fallback {SESSION}")), "{banner}");
    assert!(!banner.contains("--member-of"), "membership offered to a broker without the gate: {banner}");
    let rows = known(&r).await;
    assert!(rows.iter().any(|k| k.addr == REPO), "{rows:?}");
    assert!(!rows.iter().any(|k| k.addr == SESSION), "a session address was registered below the gate: {rows:?}");
}

/// A pin is not a session address: it wins, it joins no repo mailbox, and nothing falls back.
#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_session_keeps_its_pin_on_a_broker_that_serves_session_addresses() {
    let r = rig(NEW).await;
    let pins = r.home.join(".agent-msg-bus").join("pins");
    std::fs::create_dir_all(&pins).unwrap();
    std::fs::write(pins.join(SESSION_ID), "machine-a/thing.review").unwrap();
    let banner = session_start(&r).await;
    assert!(banner.contains("This session's address is `machine-a/thing.review`"), "{banner}");
    assert!(!banner.contains("--member-of") && !banner.contains("--fallback"), "{banner}");
    let rows = known(&r).await;
    assert!(rows.iter().any(|k| k.addr == "machine-a/thing.review"), "{rows:?}");
    assert!(!rows.iter().any(|k| k.addr == SESSION), "{rows:?}");
}

/// What is waiting is counted across both mailboxes, as `read --unread` shows it.
#[tokio::test(flavor = "multi_thread")]
async fn the_banner_counts_the_session_mailbox_and_the_repo_mailbox() {
    let r = rig(NEW).await;
    register_both(&r).await;
    send(&r, SESSION, "own").await;
    send(&r, REPO, "shared").await;
    let banner = session_start(&r).await;
    assert!(banner.contains("2 messages are waiting"), "{banner}");
}

// ---- whoami --------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn whoami_json_names_the_session_address_the_repo_address_and_the_membership() {
    let r = rig(NEW).await;
    let v = json(&r, &["whoami", "--json"]).await;
    assert_eq!(v["address"], SESSION, "{v}");
    assert_eq!(v["session_address"], SESSION, "{v}");
    assert_eq!(v["repo_address"], REPO, "{v}");
    assert_eq!(v["member_of"], REPO, "{v}");
    assert_eq!(v["fallback"], serde_json::Value::Null, "a session address has no fallback: {v}");
    assert_eq!(v["inbox"], SESSION, "{v}");
    assert_eq!(v["pinned"], false, "{v}");
}

/// Below the gate the session address IS the repo address, and the old fields mean what they did.
#[tokio::test(flavor = "multi_thread")]
async fn whoami_json_below_the_gate_keeps_the_repo_address_and_the_fallback() {
    let r = rig(OLD).await;
    let v = json(&r, &["whoami", "--json"]).await;
    assert_eq!(v["address"], REPO, "{v}");
    assert_eq!(v["session_address"], REPO, "{v}");
    assert_eq!(v["repo_address"], REPO, "{v}");
    assert_eq!(v["member_of"], serde_json::Value::Null, "{v}");
    assert_eq!(v["fallback"], SESSION, "{v}");
}

/// The text form says so too: someone reading it must not be left to guess which name they have.
#[tokio::test(flavor = "multi_thread")]
async fn whoami_text_names_the_session_address_and_how_to_watch_it() {
    let r = rig(NEW).await;
    let (ok, out, _) = run(&r, &["whoami"]).await;
    assert!(ok, "{out}");
    assert!(out.contains(&format!("address : {SESSION}")), "{out}");
    assert!(out.contains(&format!("watch {SESSION} --member-of {REPO}")), "{out}");
}

// ---- read and ack across both mailboxes ----------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn read_unread_of_a_session_address_lists_both_mailboxes_oldest_first_each_naming_its_own() {
    let r = rig(NEW).await;
    register_both(&r).await;
    let a = send(&r, REPO, "first, shared").await;
    let b = send(&r, SESSION, "second, own").await;
    let c = send(&r, REPO, "third, shared").await;
    let v = json(&r, &["read", SESSION, "--unread", "--json"]).await;
    assert_eq!(v["addr"], SESSION);
    assert_eq!(v["total"], 3, "{v}");
    assert_eq!(ids(&v), [a, b, c], "not one list, oldest first: {v}");
    let boxes: Vec<&str> = v["messages"].as_array().unwrap().iter().map(|m| m["mailbox"].as_str().unwrap()).collect();
    assert_eq!(boxes, [REPO, SESSION, REPO], "each message must say which cursor acks it: {v}");

    // `--limit` bounds the whole, and the total still counts what was not shown.
    let v = json(&r, &["read", SESSION, "--unread", "--json", "--limit", "2"]).await;
    assert_eq!((v["total"].clone(), v["messages"].as_array().unwrap().len()), (3.into(), 2), "{v}");
}

/// A read of one mailbox is exactly what it was: no `mailbox` field, no second mailbox.
#[tokio::test(flavor = "multi_thread")]
async fn reading_the_repo_address_or_asking_for_no_repo_reads_one_mailbox_with_the_old_fields() {
    let r = rig(NEW).await;
    register_both(&r).await;
    send(&r, REPO, "shared").await;
    send(&r, SESSION, "own").await;
    let repo = json(&r, &["read", REPO, "--unread", "--json"]).await;
    assert_eq!(repo["total"], 1, "{repo}");
    assert!(repo["messages"][0].get("mailbox").is_none(), "the repo address's JSON changed: {repo}");
    let own = json(&r, &["read", SESSION, "--unread", "--json", "--no-repo"]).await;
    assert_eq!(own["total"], 1, "{own}");
    assert!(own["messages"][0].get("mailbox").is_none(), "{own}");
}

/// Below the gate a name of this shape is an ordinary mailbox, as it was.
#[tokio::test(flavor = "multi_thread")]
async fn below_the_gate_a_session_shaped_name_is_read_as_one_mailbox() {
    let r = rig(OLD).await;
    register_both(&r).await;
    send(&r, REPO, "shared").await;
    send(&r, SESSION, "own").await;
    let v = json(&r, &["read", SESSION, "--unread", "--json"]).await;
    assert_eq!(v["total"], 1, "{v}");
    assert!(v["messages"][0].get("mailbox").is_none(), "{v}");
}

#[tokio::test(flavor = "multi_thread")]
async fn plain_read_and_text_read_cover_both_mailboxes_too() {
    let r = rig(NEW).await;
    register_both(&r).await;
    send(&r, REPO, "shared one").await;
    send(&r, SESSION, "own one").await;
    let (ok, out, _) = run(&r, &["read", SESSION, "--unread"]).await;
    assert!(ok, "{out}");
    assert!(out.contains("shared one") && out.contains("own one"), "{out}");
    assert!(out.contains(&format!("mailbox : {REPO}")) && out.contains(&format!("mailbox : {SESSION}")), "{out}");
    let (ok, out, _) = run(&r, &["read", SESSION]).await;
    assert!(ok, "{out}");
    assert!(out.contains("shared one") && out.contains("own one"), "the stored log omits a mailbox: {out}");
}

async fn unread_in(r: &Rig, addr: &str) -> usize {
    json(r, &["read", addr, "--unread", "--json", "--no-repo"]).await["total"].as_u64().unwrap() as usize
}

/// The shared cursor must not move past mail this session was never shown: acking up to a message in
/// its own mailbox acks the repo mailbox only as far as the repo mail at or before that id.
#[tokio::test(flavor = "multi_thread")]
async fn ack_of_a_session_address_acks_each_mailbox_only_as_far_as_the_id_reaches() {
    let r = rig(NEW).await;
    register_both(&r).await;
    send(&r, REPO, "shared, before").await;
    let own = send(&r, SESSION, "own").await;
    let later = send(&r, REPO, "shared, after").await;

    let (ok, out, err) = run(&r, &["ack", SESSION, &own]).await;
    assert!(ok, "{out}{err}");
    assert_eq!(unread_in(&r, SESSION).await, 0, "the session's own mailbox was not acked");
    assert_eq!(unread_in(&r, REPO).await, 1, "the repo cursor moved past mail after the acked id");
    assert!(out.contains(&format!("acked {SESSION} up to {own}")) && out.contains(&format!("acked {REPO} up to")), "{out}");

    let (ok, out, err) = run(&r, &["ack", SESSION, &later]).await;
    assert!(ok, "{out}{err}");
    assert_eq!(unread_in(&r, REPO).await, 0);
}

/// With no repo mail at or before the id, the shared cursor is not touched at all.
#[tokio::test(flavor = "multi_thread")]
async fn ack_leaves_the_repo_cursor_alone_when_no_repo_mail_is_that_old() {
    let r = rig(NEW).await;
    register_both(&r).await;
    let own = send(&r, SESSION, "own").await;
    send(&r, REPO, "shared, after").await;
    let (ok, out, _) = run(&r, &["ack", SESSION, &own]).await;
    assert!(ok, "{out}");
    assert!(!out.contains(&format!("acked {REPO} up to")), "the repo mailbox was acked: {out}");
    assert_eq!(unread_in(&r, REPO).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn ack_no_repo_and_ack_below_the_gate_touch_one_mailbox() {
    let r = rig(NEW).await;
    register_both(&r).await;
    send(&r, REPO, "shared").await;
    let own = send(&r, SESSION, "own").await;
    let (ok, _, _) = run(&r, &["ack", SESSION, &own, "--no-repo"]).await;
    assert!(ok);
    assert_eq!(unread_in(&r, REPO).await, 1, "--no-repo acked the repo mailbox");

    let old = rig(OLD).await;
    register_both(&old).await;
    send(&old, REPO, "shared").await;
    let own = send(&old, SESSION, "own").await;
    let (ok, _, _) = run(&old, &["ack", SESSION, &own]).await;
    assert!(ok);
    assert_eq!(unread_in(&old, REPO).await, 1, "an ack below the gate reached the repo mailbox");
}

/// A session registers its own address and never the repo's, so in a folder where nobody has
/// registered the repo address its mailbox does not exist. That is an empty mailbox, not a failure:
/// the session still reads and acks its own mail.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_reads_and_acks_its_mail_when_the_repo_address_was_never_registered() {
    let r = rig(NEW).await;
    register(&r, SESSION).await;
    let own = send(&r, SESSION, "own").await;

    let (ok, out, err) = run(&r, &["read", SESSION, "--unread", "--json"]).await;
    assert!(ok, "the read failed: {err}");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["total"], 1, "{v}");
    assert_eq!(v["messages"][0]["mailbox"], SESSION, "{v}");
    let (ok, out, err) = run(&r, &["read", SESSION, "--unread"]).await;
    assert!(ok && out.contains("1 unread"), "{out}{err}");

    let (ok, out, err) = run(&r, &["ack", SESSION, &own]).await;
    assert!(ok, "the ack failed: {err}");
    assert!(!out.contains(&format!("acked {REPO} up to")), "a mailbox that does not exist was acked: {out}");
    assert_eq!(unread_in(&r, SESSION).await, 0);
}

/// Only the repo mailbox may be missing. A session address nobody registered is still refused, by
/// its own name, whichever mailbox is asked first, and a read does not talk about acking.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_address_nobody_registered_is_still_refused_by_name() {
    let r = rig(NEW).await;
    register(&r, REPO).await;
    let own = send(&r, REPO, "shared").await;
    for args in [vec!["read", SESSION, "--unread"], vec!["ack", SESSION, &own]] {
        let (ok, out, err) = run(&r, &args).await;
        assert!(!ok, "{args:?} succeeded: {out}");
        assert!(err.contains(&format!("no registration answers to '{SESSION}'")), "{args:?}: {err}");
        assert_eq!(err.contains("Refusing to ack"), args[0] == "ack", "{args:?}: {err}");
    }
    assert_eq!(unread_in(&r, REPO).await, 1, "a refused ack moved the shared cursor");
}

// ---- ack names who acked -------------------------------------------------------------------------

type Sock = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn member(rig: &Rig, addr: &str) -> Sock {
    let host = rig.base.strip_prefix("http://").unwrap();
    let url = format!("ws://{host}/sub?addr={}&member_of={}&token={TOKEN}", urlencode(addr), urlencode(REPO));
    tokio_tungstenite::connect_async(url).await.unwrap().0
}

async fn next_frame(sock: &mut Sock, within: Duration) -> Option<serde_json::Value> {
    tokio::time::timeout(within, async {
        while let Some(Ok(m)) = sock.next().await {
            if let tungstenite::Message::Text(t) = m {
                return serde_json::from_str(&t).ok();
            }
        }
        None
    })
    .await
    .unwrap_or_default()
}

/// The CLI sends `by`, so the broker leaves the acker's own socket out of the cursor frame and sends
/// it to the other member. Without `by` both would be told.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cli_ack_names_the_acker_so_only_the_other_member_hears_the_cursor_move() {
    let r = rig(NEW).await;
    let mut mine = member(&r, SESSION).await;
    let mut theirs = member(&r, OTHER).await;
    let id = send(&r, REPO, "shared").await;
    for s in [&mut mine, &mut theirs] {
        assert_eq!(next_frame(s, WAIT).await.expect("repo mail not pushed")["id"], id.as_str());
    }
    let (ok, out, err) = run(&r, &["ack", SESSION, &id]).await;
    assert!(ok, "{out}{err}");
    let heard = next_frame(&mut theirs, WAIT).await.expect("the other member was not told");
    assert_eq!((heard["frame"].as_str(), heard["mailbox"].as_str()), (Some("cursor"), Some(REPO)), "{heard}");
    assert!(next_frame(&mut mine, Duration::from_millis(500)).await.is_none(), "the acker was told of its own ack");
}

// ---- watch ---------------------------------------------------------------------------------------

/// A relay in front of the rig's broker, on a free port.
async fn relay_for(r: &Rig) -> String {
    let rstate = agent_msg_bus::relay::RelayState {
        broker: Arc::new(r.base.clone()),
        token: Arc::new(TOKEN.to_string()),
        busy: Arc::new(Mutex::new(std::collections::HashSet::new())),
        tls: agent_msg_bus::tls::client_config(None).unwrap(),
    };
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay = format!("127.0.0.1:{}", l.local_addr().unwrap().port());
    // The real relay behind a `/health` of a 0.5.0 build, as the broker is: the gate asks the relay
    // `watch` connects through, and this build is still 0.4.x until the release commit.
    let fronted = axum::Router::new()
        .route(
            "/health",
            axum::routing::get(|| async { axum::Json(serde_json::json!({"ok": true, "role": "relay", "version": NEW})) }),
        )
        .fallback_service(agent_msg_bus::relay::app(rstate));
    tokio::spawn(async move { axum::serve(l, fronted).await.unwrap() });
    relay
}

/// `watch` with `args`, its stdout lines on a channel. Killed by the caller.
fn spawn_watch(r: &Rig, relay: &str, args: &[&str]) -> (std::process::Child, std::sync::mpsc::Receiver<String>) {
    let mut c = command(r);
    c.arg("watch").args(args).args(["--relay", relay]).stdout(Stdio::piped()).stderr(Stdio::null());
    let mut child = c.spawn().unwrap();
    let out = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    std::thread::spawn(move || {
        for line in std::io::BufRead::lines(std::io::BufReader::new(out)).map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    (child, rx)
}

/// Every line until one contains `needle` (returned), or `WAIT` passes (the lines seen are the error).
fn until_line(rx: &std::sync::mpsc::Receiver<String>, needle: &str) -> Result<String, Vec<String>> {
    let deadline = std::time::Instant::now() + WAIT;
    let mut seen = Vec::new();
    while let Some(left) = deadline.checked_duration_since(std::time::Instant::now()) {
        match rx.recv_timeout(left) {
            Ok(l) if l.contains(needle) => return Ok(l),
            Ok(l) => seen.push(l),
            Err(_) => break,
        }
    }
    Err(seen)
}

/// `watch <session address>` reads the repo mailbox too, with no flag: the default for a derived
/// session address, on a broker that serves them. The relay is the real one, in front of the broker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_of_a_session_address_reads_the_repo_mailbox_by_default() {
    let r = rig(NEW).await;
    let relay = relay_for(&r).await;
    register_both(&r).await;
    send(&r, REPO, "for the repo").await;
    let (mut child, rx) = spawn_watch(&r, &relay, &[SESSION]);
    let found = blocking(move || until_line(&rx, "for the repo")).await;
    let _ = child.kill();
    let _ = child.wait();
    let line = found.unwrap_or_else(|seen| panic!("no repo mail through `watch <session address>`: {seen:?}"));
    let v: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(v["mailbox"], REPO, "{v}");
}

/// Below the gate `<repo>.<8 hex>` is the old fallback name: it connected with no membership, and the
/// relay refuses a membership there, so the default must not add one. Own mail still arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_of_a_session_shaped_name_below_the_gate_adds_no_membership() {
    let r = rig(OLD).await;
    let relay = relay_for(&r).await;
    register_both(&r).await;
    send(&r, SESSION, "for the fallback name").await;
    let (mut child, rx) = spawn_watch(&r, &relay, &[SESSION]);
    let found = blocking(move || until_line(&rx, "for the fallback name")).await;
    let _ = child.kill();
    let _ = child.wait();
    let line = found.unwrap_or_else(|seen| panic!("a below-the-gate watch of a fallback name got nothing: {seen:?}"));
    assert!(!line.contains("upstream_too_old"), "{line}");
}

/// `--no-repo` is the way out for a pin that has a session address's shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_no_repo_does_not_read_the_repo_mailbox() {
    let r = rig(NEW).await;
    let relay = relay_for(&r).await;
    register_both(&r).await;
    send(&r, REPO, "for the repo").await;
    send(&r, SESSION, "own mail").await;
    let (mut child, rx) = spawn_watch(&r, &relay, &[SESSION, "--no-repo"]);
    // The own mail is replayed first, and the repo mail would follow it at once if it were read.
    let found = blocking(move || {
        let own = until_line(&rx, "own mail")?;
        let more = rx.recv_timeout(Duration::from_millis(800));
        Ok::<_, Vec<String>>((own, more.ok()))
    })
    .await;
    let _ = child.kill();
    let _ = child.wait();
    let (own, more) = found.unwrap_or_else(|seen| panic!("no own mail: {seen:?}"));
    assert!(own.contains("own mail"));
    assert!(more.as_deref().is_none_or(|l| !l.contains("for the repo")), "the repo mailbox was read: {more:?}");
}

// ---- whoami among sibling sessions ---------------------------------------------------------------

/// Two live session addresses are siblings by name (`<repo>.<8 hex>`), and `whoami` once read every
/// such name as a leftover to `migrate` onto the repo address, which would take a live session's
/// mailbox from it. It must say nothing of the kind, as either session and as a session with no
/// usable id (which keeps the repo address).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whoami_never_offers_to_migrate_a_live_sessions_mailbox() {
    let r = rig(NEW).await;
    register_both(&r).await;
    let c = Client::new(&r.base, TOKEN);
    blocking(move || c.register(OTHER, "99999999-1", "machine-a", "thing", "/x", 1).unwrap()).await;
    send(&r, OTHER, "unread, and not a leftover").await;
    let mut sockets = vec![member(&r, SESSION).await, member(&r, OTHER).await];
    for id in [SESSION_ID, "99999999-0000-0000-0000-000000000000", "not-a-hex-id"] {
        let (ok, out, err) = run_as(&r, id, &["whoami"]).await;
        assert!(ok, "{out}{err}");
        for said in [&out, &err] {
            assert!(!said.contains("migrate"), "as {id}: whoami suggests migrating a live session: {said}");
            assert!(!said.contains("NOT aliased"), "as {id}: {said}");
        }
    }
    sockets.clear();
}

// ---- the relay is in the gate --------------------------------------------------------------------
//
// A session's `watch` connects through the machine's relay, and a relay older than 0.5.0 drops
// `member_of`. So the gate is open only if the broker AND the relay in use are new enough; a broker
// at 0.5.0 behind a relay nobody restarted must keep every session on the repo address.

const OLD_RELAY: &str = "0.4.42";

fn relay_says(v: &str) -> Option<serde_json::Value> {
    Some(serde_json::json!({"ok": true, "role": "relay", "version": v}))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_broker_behind_an_old_relay_keeps_the_hook_on_the_repo_address_and_says_why() {
    let r = rig_with_relay(NEW, relay_says(OLD_RELAY)).await;
    let banner = session_start(&r).await;
    assert!(banner.contains(&format!("This session's address is `{REPO}`")), "{banner}");
    assert!(!banner.contains("--member-of"), "membership offered through a relay that drops it: {banner}");
    assert!(
        banner.contains(&format!("relay {OLD_RELAY} is older than 0.5.0; restart it to use session addresses")),
        "the banner does not say why: {banner}"
    );
    let rows = known(&r).await;
    assert!(!rows.iter().any(|k| k.addr == SESSION), "a session address was registered: {rows:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relay_that_reports_no_version_closes_the_gate() {
    let r = rig_with_relay(NEW, Some(serde_json::json!({"ok": true, "role": "relay"}))).await;
    let banner = session_start(&r).await;
    assert!(banner.contains(&format!("This session's address is `{REPO}`")), "{banner}");
    assert!(banner.contains("relay reports no version") && banner.contains("restart it"), "{banner}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_relay_in_front_of_a_new_broker_opens_the_gate() {
    let r = rig_with_relay(NEW, relay_says("0.5.0")).await;
    let banner = session_start(&r).await;
    assert!(banner.contains(&format!("This session's address is `{SESSION}`")), "{banner}");
    // The gate's own reasons, not any "older than": a client newer than its broker is told so
    // by the version notice, which is right and has nothing to do with the gate.
    assert!(
        !banner.contains("to use session addresses") && !banner.contains("session addresses need"),
        "{banner}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn whoami_names_the_old_relay_and_keeps_the_repo_address() {
    let r = rig_with_relay(NEW, relay_says(OLD_RELAY)).await;
    let v = json(&r, &["whoami", "--json"]).await;
    assert_eq!(v["address"], REPO, "{v}");
    assert_eq!(v["member_of"], serde_json::Value::Null, "{v}");
    let (ok, out, err) = run(&r, &["whoami"]).await;
    assert!(ok, "{out}{err}");
    assert!(out.contains(&format!("relay {OLD_RELAY} is older than 0.5.0; restart it")), "{out}");
}

/// `read` and `ack` of a session address cover the repo mailbox only through a relay that carries
/// the membership: an old relay would never push the repo mail, so the client must not pretend.
#[tokio::test(flavor = "multi_thread")]
async fn read_and_ack_do_not_cover_the_repo_mailbox_behind_an_old_relay() {
    let r = rig_with_relay(NEW, relay_says(OLD_RELAY)).await;
    register_both(&r).await;
    send(&r, REPO, "shared").await;
    let own = send(&r, SESSION, "mine").await;
    let v = json(&r, &["read", SESSION, "--unread", "--json"]).await;
    assert_eq!(v["messages"].as_array().unwrap().len(), 1, "the repo mailbox was read through an old relay: {v}");
    let (ok, out, err) = run(&r, &["ack", SESSION, &own]).await;
    assert!(ok, "{out}{err}");
    assert!(!out.contains(&format!("acked {REPO} up to")), "the repo cursor was moved: {out}");
}

#[tokio::test(flavor = "multi_thread")]
async fn watch_adds_no_membership_through_an_old_relay() {
    let r = rig_with_relay(NEW, relay_says(OLD_RELAY)).await;
    let relay = r.relay.clone();
    let (mut child, _rx) = spawn_watch(&r, &relay, &[SESSION]);
    let deadline = std::time::Instant::now() + WAIT;
    while r.subs.lock().unwrap().is_empty() {
        assert!(std::time::Instant::now() < deadline, "watch never reached the relay");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = child.kill();
    let q = r.subs.lock().unwrap()[0].clone();
    assert!(q.contains("addr=") && !q.contains("member_of"), "membership sent to an old relay: {q}");
}

// ---- ack's default `by` --------------------------------------------------------------------------

/// `ack <repo> <id>` is what a session does with repo mail, and the broker records `by` on a drained
/// copy as who handled it. It must be this session's own address, not the repo's.
#[tokio::test(flavor = "multi_thread")]
async fn ack_of_the_repo_mailbox_records_this_session_as_the_handler_by_default() {
    let r = rig(NEW).await;
    register_both(&r).await;
    let base = r.base.clone();
    let gone = "machine-a/thing.eeeeeeee";
    let reg = Client::new(&base, TOKEN);
    blocking(move || reg.register(gone, "x", "machine-a", "thing", "/x", 2).unwrap()).await;
    send(&r, gone, "left behind").await;
    let drained =
        agent_msg_bus::server::sweep_drains(&r.state, time::OffsetDateTime::now_utc() + time::Duration::minutes(40), Duration::from_secs(30 * 60));
    assert!(drained.contains(&gone.to_string()), "{drained:?}");
    let (unread, _) = {
        let c = Client::new(&base, TOKEN);
        blocking(move || c.read_unread(REPO, 10).unwrap()).await
    };
    let copy = unread.iter().find(|m| m.drained_from.as_deref() == Some(gone)).expect("no drained copy").id.clone();

    let (ok, out, err) = run(&r, &["ack", REPO, &copy]).await;
    assert!(ok, "{out}{err}");
    let by = {
        let c = Client::new(&base, TOKEN);
        let id = copy.clone();
        blocking(move || c.read(REPO, None, 20).unwrap().into_iter().find(|m| m.id == id).unwrap().handled_by).await
    };
    assert_eq!(by.as_deref(), Some(SESSION), "the handler recorded was not this session");

    // An explicit --by still wins.
    let (ok, _, err) = run(&r, &["ack", REPO, &copy, "--by", OTHER]).await;
    assert!(ok, "{err}");
}

/// With no session address to derive (no session id), the address argument is the handler, as before.
#[tokio::test(flavor = "multi_thread")]
async fn ack_without_a_derivable_session_address_falls_back_to_the_address_argument() {
    let r = rig(NEW).await;
    register_both(&r).await;
    let base = r.base.clone();
    let gone = "machine-a/thing.eeeeeeee";
    let reg = Client::new(&base, TOKEN);
    blocking(move || reg.register(gone, "x", "machine-a", "thing", "/x", 2).unwrap()).await;
    send(&r, gone, "left behind").await;
    agent_msg_bus::server::sweep_drains(&r.state, time::OffsetDateTime::now_utc() + time::Duration::minutes(40), Duration::from_secs(30 * 60));
    let copy = {
        let c = Client::new(&base, TOKEN);
        blocking(move || c.read_unread(REPO, 10).unwrap().0.into_iter().find(|m| m.drained_from.is_some()).unwrap().id).await
    };
    let (ok, out, err) = run_as(&r, "", &["ack", REPO, &copy]).await;
    assert!(ok, "{out}{err}");
    let c = Client::new(&base, TOKEN);
    let by = blocking(move || c.read(REPO, None, 20).unwrap().into_iter().find(|m| m.id == copy).unwrap().handled_by).await;
    assert_eq!(by.as_deref(), Some(REPO));
}
