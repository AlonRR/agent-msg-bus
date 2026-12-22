//! A message a sender addresses to its own address is delivered like any other mail.
//!
//! "Its own" is string equality of `to` and `from`. A pattern or a group that merely matches the
//! sender still skips it, and mail a sender addressed to itself under an older broker, which never
//! delivered it, does not turn up as unread after the upgrade.

mod common;

use agent_msg_bus::client::Client;
use agent_msg_bus::hub::{Auth, Hub};
use agent_msg_bus::server::{app, AppState};
use agent_msg_bus::store::{NewMessage, Store};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_tungstenite::tungstenite;

const TOKEN: &str = "self-send-test-token"; // secret-gate: allow (a test fixture)
const ME: &str = "machine-a/me";
const PEER: &str = "machine-a/peer";
const REPO: &str = "machine-a/thing";
const SESSION: &str = "machine-a/thing.0123abcd";
const SOON: Duration = Duration::from_secs(8);
const QUIET: Duration = Duration::from_millis(700);
static N: AtomicU32 = AtomicU32::new(0);

struct Rig {
    base: String,
    db: PathBuf,
    state: AppState,
}

async fn rig() -> Rig {
    let n = N.fetch_add(1, Ordering::SeqCst);
    let dir = common::scratch(&format!("amb-selfsend-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("tokens.json"), format!(r#"{{"machine-a":"{TOKEN}"}}"#)).unwrap();
    let db = dir.join("bus.db");
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(db.to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(Auth::from_file(dir.join("tokens.json").to_str().unwrap()).unwrap()),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let served = state.clone();
    tokio::spawn(async move { axum::serve(listener, app(served)).await.unwrap() });
    Rig { base: format!("http://127.0.0.1:{port}"), db, state }
}

async fn blocking<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    tokio::task::spawn_blocking(f).await.unwrap()
}

async fn with<R: Send + 'static>(r: &Rig, f: impl FnOnce(Client) -> R + Send + 'static) -> R {
    let base = r.base.clone();
    blocking(move || f(Client::new(&base, TOKEN))).await
}

async fn register(r: &Rig, addr: &'static str) {
    with(r, move |c| c.register(addr, "s", "machine-a", "r", "/w", 1).unwrap()).await;
}

/// `POST /send`, with the whole reply.
async fn post_send(r: &Rig, from: &str, to: &str, extra: Value) -> Value {
    let mut body = json!({"from": from, "to": to, "kind": "request", "subject": "s", "body": "b"});
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    let url = format!("{}/send", r.base);
    blocking(move || {
        ureq::post(&url).set("Authorization", &format!("Bearer {TOKEN}")).send_json(body).unwrap().into_json().unwrap()
    })
    .await
}

async fn unread(r: &Rig, addr: &'static str) -> Vec<String> {
    let (got, total) = with(r, move |c| c.read_unread(addr, 100).unwrap()).await;
    assert_eq!(got.len(), total, "the total counts what is listed");
    got.into_iter().map(|m| m.id).collect()
}

type Sock = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(r: &Rig, query: &str) -> Sock {
    let host = r.base.strip_prefix("http://").unwrap();
    let url = format!("ws://{host}/sub?{query}&token={TOKEN}"); // secret-gate: allow (the test fixture)
    let (sock, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    // The claim is made before the upgrade answers; the replay follows at once.
    sock
}

async fn next_msg(sock: &mut Sock, within: Duration) -> Option<Value> {
    let until = tokio::time::Instant::now() + within;
    loop {
        let left = until.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(left, sock.next()).await {
            Ok(Some(Ok(tungstenite::Message::Text(t)))) => {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v.get("id").is_some() {
                    return Some(v);
                }
            }
            Ok(Some(Ok(_))) => continue,
            _ => return None,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_offline_self_send_is_queued_counted_and_acked_like_any_mail() {
    let r = rig().await;
    register(&r, ME).await;
    let v = post_send(&r, ME, ME, json!({})).await;
    let id = v["id"].as_str().unwrap().to_string();
    assert_eq!(v["pushed_to"], 0, "{v}");
    let note = v["note"].as_str().unwrap_or_default();
    assert!(note.starts_with("queued") && !note.contains("never sent"), "{v}");

    assert_eq!(unread(&r, ME).await, std::slice::from_ref(&id));
    let pending = with(&r, |c| c.pending(None, "request").unwrap()).await;
    assert_eq!(pending["addresses"][0]["pending"], 1, "{pending}");
    assert_eq!(r.state.store.lock().unwrap().pending_for(ME).unwrap().len(), 1);

    let up_to = id.clone();
    with(&r, move |c| c.ack(ME, &up_to).unwrap()).await;
    assert!(unread(&r, ME).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_self_send_is_replayed_to_a_connecting_sender_and_pushed_to_a_live_one_once() {
    let r = rig().await;
    register(&r, ME).await;
    let queued = post_send(&r, ME, ME, json!({})).await;
    let mut sock = connect(&r, &format!("addr={ME}")).await;
    let frame = next_msg(&mut sock, SOON).await.expect("not replayed");
    assert_eq!(frame["id"], queued["id"]);
    assert!(next_msg(&mut sock, QUIET).await.is_none(), "replayed twice");

    let live = post_send(&r, ME, ME, json!({})).await;
    assert_eq!(live["pushed_to"], 1, "{live}");
    assert!(live["note"].is_null(), "{live}");
    let frame = next_msg(&mut sock, SOON).await.expect("not pushed its own message");
    assert_eq!(frame["id"], live["id"]);
    assert!(next_msg(&mut sock, QUIET).await.is_none(), "pushed twice");
    let ids = [queued["id"].as_str().unwrap().to_string(), live["id"].as_str().unwrap().to_string()];
    assert_eq!(unread(&r, ME).await, ids);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pattern_or_group_matching_only_the_sender_still_skips_it() {
    let r = rig().await;
    register(&r, ME).await;
    r.state.store.lock().unwrap().list_add("group/solo", ME).unwrap().unwrap();
    let mut sock = connect(&r, &format!("addr={ME}")).await;
    for to in ["machine-a/*", "group/solo"] {
        let v = post_send(&r, ME, to, json!({})).await;
        assert_eq!(v["pushed_to"], 0, "{to}: {v}");
        assert!(v["note"].as_str().unwrap_or_default().contains("never sent its own message"), "{to}: {v}");
    }
    assert!(next_msg(&mut sock, QUIET).await.is_none(), "the sender was pushed its own broadcast");
    assert!(unread(&r, ME).await.is_empty());
}

/// A row as an older broker left it: a sender's message to itself, with nothing saying it is to be
/// delivered. Such a row was never shown, and an upgrade must not make it unread.
#[tokio::test(flavor = "multi_thread")]
async fn a_self_send_stored_before_the_upgrade_stays_unseen() {
    let r = rig().await;
    register(&r, ME).await;
    let old = post_send(&r, PEER, ME, json!({})).await["id"].as_str().unwrap().to_string();
    {
        let c = rusqlite::Connection::open(&r.db).unwrap();
        // The columns an older broker names, and no others.
        c.execute(
            "INSERT INTO messages(id, ts, sender, recipient, kind, subject, body, reply_to)
             VALUES ('20990101T000000000-000000001', '2099-01-01T00:00:00Z', ?1, ?1, 'request', 'old', '', '')",
            [ME],
        )
        .unwrap();
    }
    assert_eq!(unread(&r, ME).await, [old]);
    let pending = with(&r, |c| c.pending(None, "request").unwrap()).await;
    assert_eq!(pending["addresses"][0]["pending"], 1, "the feed's count includes an old self-send: {pending}");
    let mut sock = connect(&r, &format!("addr={ME}")).await;
    assert_eq!(next_msg(&mut sock, SOON).await.expect("the peer's mail")["from"], PEER);
    assert!(next_msg(&mut sock, QUIET).await.is_none(), "an old self-send was replayed");
    // A restarted broker reads the same: the migration does not mark old rows.
    let reopened = Store::open(r.db.to_str().unwrap()).unwrap();
    assert_eq!(reopened.pending_for(ME).unwrap().len(), 1);
}

/// A sender that asked for a receipt is told so in the reply, so acking its own message makes one.
#[tokio::test(flavor = "multi_thread")]
async fn a_receipt_asked_for_on_a_self_send_arrives_once() {
    let r = rig().await;
    register(&r, ME).await;
    let v = post_send(&r, ME, ME, json!({"receipt": true})).await;
    assert_eq!(v["receipt"], true);
    let id = v["id"].as_str().unwrap().to_string();
    let up_to = id.clone();
    with(&r, move |c| c.ack(ME, &up_to).unwrap()).await;
    let (got, _) = with(&r, |c| c.read_unread(ME, 100).unwrap()).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].kind, "receipt");
    assert!(got[0].subject.contains(&id) || got[0].body.contains(&id), "{got:?}");
    let up_to = got[0].id.clone();
    with(&r, move |c| c.ack(ME, &up_to).unwrap()).await;
    assert!(unread(&r, ME).await.is_empty(), "a receipt for a receipt");
}

/// `replace` stores a new message, and a replaced self-send must be delivered like the first.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_self_send_is_delivered() {
    let r = rig().await;
    register(&r, ME).await;
    let id = post_send(&r, ME, ME, json!({})).await["id"].as_str().unwrap().to_string();
    let new = {
        let store = r.state.store.lock().unwrap();
        let m = NewMessage {
            from: ME.into(),
            to: ME.into(),
            kind: "request".into(),
            subject: "better".into(),
            body: String::new(),
            reply_to: String::new(),
        };
        store.replace(&id, &m, false).unwrap().unwrap()
    };
    assert_eq!(unread(&r, ME).await, [new]);
}

/// A session address and its repo address are different addresses, so a send from one to the other
/// is not a self-send. What the sending session sees is what it saw before: nothing is pushed to
/// it, and a read covering the repo mailbox lists it there, as the repo mailbox's mail.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_sending_to_its_repo_address_reads_it_in_the_repo_mailbox_and_is_not_pushed_it() {
    let r = rig().await;
    register(&r, REPO).await;
    register(&r, SESSION).await;
    let mut sock = connect(&r, &format!("addr={SESSION}&member_of={REPO}")).await;
    let v = post_send(&r, SESSION, REPO, json!({})).await;
    let id = v["id"].as_str().unwrap().to_string();
    assert_eq!(v["pushed_to"], 0, "{v}");
    assert!(next_msg(&mut sock, QUIET).await.is_none());
    assert!(unread(&r, SESSION).await.is_empty(), "not in the session's own mailbox");
    assert_eq!(unread(&r, REPO).await, std::slice::from_ref(&id));
    let (covering, total) = with(&r, |c| c.read_unread_covering(SESSION, REPO, 100).unwrap()).await;
    assert_eq!(total, 1);
    assert_eq!((covering[0].0.id.as_str(), covering[0].1.as_str()), (id.as_str(), REPO));
}
