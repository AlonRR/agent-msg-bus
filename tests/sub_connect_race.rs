//! A message sent while a socket is connecting is delivered once.
//!
//! `/sub` claims the address (so the hub starts pushing live mail to it) in the HTTP handler, and
//! the socket reads its unacked backlog only after the upgrade. A message sent in between is in
//! both. The window is a few microseconds, so these tests hold it open with `SUB_REPLAY_GATE`, a
//! test seam that parks the socket just before it reads the backlog. The gate is process-wide, so
//! this file's tests run one at a time.

mod common;

use agent_msg_bus::hub::{Auth, Binding, Hub};
use agent_msg_bus::server::{app, AppState, SUB_REPLAY_GATE};
use agent_msg_bus::store::Store;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

const TOKEN_A: &str = "connect-race-token-a"; // secret-gate: allow
const TOKEN_B: &str = "connect-race-token-b"; // secret-gate: allow
const FROM: &str = "machine-a/sender";
const TO: &str = "machine-b/inbox";
const REPO: &str = "machine-b/repo";
const OTHER: &str = "machine-b/other";
const SESSION: &str = "machine-b/repo.0a1b2c3d";

/// Serialises the tests: they share the process-wide gate.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Rig {
    base: String,
}

async fn rig(name: &str) -> Rig {
    let dir = common::scratch(&format!("amb-connect-race-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let tokens = dir.join("tokens.json");
    std::fs::write(&tokens, format!(r#"{{"machine-a":"{TOKEN_A}","machine-b":"{TOKEN_B}"}}"#)).unwrap();
    let auth = Auth::from_file(tokens.to_str().unwrap()).unwrap().with_binding(Binding::Enforce);
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(auth),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let routes = app(state);
    tokio::spawn(async move {
        axum::serve(listener, routes).await.unwrap();
    });
    let r = Rig { base: format!("http://127.0.0.1:{port}") };
    // Registered first: a subscribe that has to create its row starts at the head of the log, so
    // mail sent before it would not be backlog.
    for a in [FROM, TO, REPO, SESSION, OTHER] {
        let (url, tok) = (format!("{}/register", r.base), if a == FROM { TOKEN_A } else { TOKEN_B });
        let auth = format!("Bearer {tok}");
        tokio::task::spawn_blocking(move || {
            ureq::post(&url).set("Authorization", &auth).send_json(json!({"addr": a})).unwrap();
        })
        .await
        .unwrap();
    }
    r
}

async fn send(r: &Rig, to: &str, subject: &str) -> String {
    let (url, auth) = (format!("{}/send", r.base), format!("Bearer {TOKEN_A}"));
    let body = json!({"from": FROM, "to": to, "kind": "request", "subject": subject, "body": "b", "reply_to": ""});
    let v: Value = tokio::task::spawn_blocking(move || {
        ureq::post(&url).set("Authorization", &auth).send_json(body).unwrap().into_json::<Value>().unwrap()
    })
    .await
    .unwrap();
    v["id"].as_str().unwrap_or_else(|| panic!("no id in {v}")).to_string()
}

/// Message frames until the socket has been quiet for `quiet`: (id, replay flag).
async fn frames_until_quiet<S>(ws: &mut S, quiet: Duration) -> Vec<(String, bool)>
where
    S: futures_util::Stream<Item = Result<tokio_tungstenite::tungstenite::Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let mut got = Vec::new();
    while let Ok(Some(Ok(frame))) = tokio::time::timeout(quiet, ws.next()).await {
        let Ok(text) = frame.into_text() else { continue };
        let Ok(v) = serde_json::from_str::<Value>(&text) else { continue };
        if let Some(i) = v.get("id").and_then(|i| i.as_str()) {
            got.push((i.to_string(), v["replay"].as_bool().unwrap_or(false)));
        }
    }
    got
}

fn ws_url(r: &Rig, query: &str) -> String {
    format!("{}/sub?{query}&token={TOKEN_B}", r.base.replace("http://", "ws://")) // secret-gate: allow
}

/// Opens the socket with the replay parked, sends `during` while it is parked, then lets it go.
/// `before` is sent first, while nobody listens, so it is plain backlog.
async fn connect_with_sends(r: &Rig, query: &str, before: &[(&str, &str)], during: &[(&str, &str)]) -> (Vec<String>, Vec<String>, Vec<(String, bool)>) {
    let mut before_ids = Vec::new();
    for (to, s) in before {
        before_ids.push(send(r, to, s).await);
    }
    let gate = Arc::new(Semaphore::new(0));
    *SUB_REPLAY_GATE.lock().unwrap() = Some(gate.clone());
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_url(r, query)).await.unwrap();
    let mut during_ids = Vec::new();
    for (to, s) in during {
        during_ids.push(send(r, to, s).await);
    }
    gate.add_permits(1);
    let got = frames_until_quiet(&mut ws, Duration::from_millis(700)).await;
    *SUB_REPLAY_GATE.lock().unwrap() = None;
    (before_ids, during_ids, got)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_sent_while_the_socket_connects_arrives_once() {
    let _one = ONE_AT_A_TIME.lock().await;
    let r = rig("plain").await;
    let (before, during, got) =
        connect_with_sends(&r, &format!("addr={TO}"), &[(TO, "old")], &[(TO, "racing")]).await;
    let ids: Vec<&str> = got.iter().map(|(i, _)| i.as_str()).collect();
    assert_eq!(ids, [before[0].as_str(), during[0].as_str()], "each message exactly once, in order: {got:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_member_gets_racing_messages_from_both_mailboxes_once() {
    let _one = ONE_AT_A_TIME.lock().await;
    let r = rig("member").await;
    let (_, during, got) =
        connect_with_sends(&r, &format!("addr={SESSION}&member_of={REPO}"), &[], &[(REPO, "to the repo"), (SESSION, "to me")]).await;
    let ids: Vec<&str> = got.iter().map(|(i, _)| i.as_str()).collect();
    let mut want: Vec<&str> = during.iter().map(String::as_str).collect();
    want.sort();
    let mut have = ids.clone();
    have.sort();
    assert_eq!(have, want, "each message exactly once: {got:?}");
}

/// A sender's message to itself is pushed live and read into the backlog like any other, so it
/// must be skipped the same way.
#[tokio::test(flavor = "multi_thread")]
async fn a_self_send_made_while_the_socket_connects_arrives_once() {
    let _one = ONE_AT_A_TIME.lock().await;
    let r = rig("self").await;
    let gate = Arc::new(Semaphore::new(0));
    *SUB_REPLAY_GATE.lock().unwrap() = Some(gate.clone());
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_url(&r, &format!("addr={TO}"))).await.unwrap();
    let url = format!("{}/send", r.base);
    let id = tokio::task::spawn_blocking(move || {
        let v: Value = ureq::post(&url)
            .set("Authorization", &format!("Bearer {TOKEN_B}"))
            .send_json(json!({"from": TO, "to": TO, "subject": "mine", "body": ""}))
            .unwrap()
            .into_json()
            .unwrap();
        v["id"].as_str().unwrap().to_string()
    })
    .await
    .unwrap();
    gate.add_permits(1);
    let got = frames_until_quiet(&mut ws, Duration::from_millis(700)).await;
    *SUB_REPLAY_GATE.lock().unwrap() = None;
    let ids: Vec<&str> = got.iter().map(|(i, _)| i.as_str()).collect();
    assert_eq!(ids, [id.as_str()], "exactly once: {got:?}");
}

/// The skip must not eat a message that was not replayed: one sent after the backlog was read is
/// still pushed.
#[tokio::test(flavor = "multi_thread")]
async fn a_message_sent_after_the_replay_is_still_pushed_live() {
    let _one = ONE_AT_A_TIME.lock().await;
    let r = rig("later").await;
    let (_, during, mut got) = connect_with_sends(&r, &format!("addr={TO}"), &[], &[(TO, "racing")]).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, during[0]);
    got.clear();
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_url(&r, &format!("addr={OTHER}"))).await.unwrap();
    let live = send(&r, OTHER, "live").await;
    let seen = frames_until_quiet(&mut ws, Duration::from_millis(700)).await;
    assert_eq!(seen, [(live, false)], "a live push is not a replay");
}
