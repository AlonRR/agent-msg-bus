//! A repeat key on `/send`: a sender that does not know whether its send arrived sends it again
//! with the same key, and the broker answers with the first message's id and stores nothing.
//!
//! Over a real broker and a real socket. The signed cases encode the request by hand, so they also
//! pin the version 2 encoding another client must reproduce (docs/usage.md).

mod common;

use agent_msg_bus::hub::{Auth, Binding, Hub};
use agent_msg_bus::server::{app, AppState};
use agent_msg_bus::sign::{self, Signers};
use agent_msg_bus::store::Store;
use ed25519_dalek::{Signer, SigningKey};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

const TOKEN_A: &str = "repeat-key-token-a"; // secret-gate: allow
const TOKEN_B: &str = "repeat-key-token-b"; // secret-gate: allow
const FROM: &str = "machine-a/sender";
const TO: &str = "machine-b/inbox";
const KEYED: &str = "machine-a/signs";
static N: AtomicU32 = AtomicU32::new(0);

struct Rig {
    base: String,
    dir: PathBuf,
    state: AppState,
    signing: SigningKey,
}

async fn rig() -> Rig {
    let n = N.fetch_add(1, Ordering::SeqCst);
    let dir = common::scratch(&format!("amb-repeat-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir); // never inherit an earlier run's files
    std::fs::create_dir_all(dir.join("home")).unwrap();
    let tokens = dir.join("tokens.json");
    std::fs::write(&tokens, format!(r#"{{"machine-a":"{TOKEN_A}","machine-b":"{TOKEN_B}"}}"#)).unwrap();
    let signing = sign::new_key().unwrap();
    let keys = dir.join("keys.json");
    std::fs::write(&keys, format!(r#"{{"{KEYED}":"{}"}}"#, sign::public_hex(&signing))).unwrap();
    let auth = Auth::from_file(tokens.to_str().unwrap())
        .unwrap()
        .with_binding(Binding::Enforce)
        .with_signers(Signers::from_file(keys.to_str().unwrap()).unwrap());
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(auth),
    };
    let base = listen(app(state.clone())).await;
    let r = Rig { base, dir, state, signing };
    for (t, a) in [(TOKEN_A, FROM), (TOKEN_B, TO)] {
        let (c, v) = post(&r, t, "/register", json!({"addr": a})).await;
        assert_eq!(c, 200, "{v}");
    }
    r
}

async fn listen(routes: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, routes).await.unwrap();
    });
    format!("http://127.0.0.1:{port}")
}

async fn blocking<F, R>(f: F) -> R
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    tokio::task::spawn_blocking(f).await.unwrap()
}

fn answer(resp: Result<ureq::Response, ureq::Error>) -> (u16, Value) {
    let (code, text) = match resp {
        Ok(r) => (r.status(), r.into_string().unwrap()),
        Err(ureq::Error::Status(c, r)) => (c, r.into_string().unwrap()),
        Err(e) => panic!("transport error: {e}"),
    };
    (code, serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

async fn post(r: &Rig, token: &str, path: &str, body: Value) -> (u16, Value) {
    let (url, auth) = (format!("{}{}", r.base, path), format!("Bearer {token}"));
    blocking(move || answer(ureq::post(&url).set("Authorization", &auth).send_json(body))).await
}

async fn log_of(r: &Rig, token: &str, addr: &str) -> Vec<Value> {
    let (url, auth) = (format!("{}/messages?addr={addr}&limit=100", r.base), format!("Bearer {token}"));
    let (c, v) = blocking(move || answer(ureq::get(&url).set("Authorization", &auth).call())).await;
    assert_eq!(c, 200, "{v}");
    v["messages"].as_array().unwrap().clone()
}

fn keyed(key: &str) -> Value {
    json!({"from": FROM, "to": TO, "kind": "request", "subject": "s", "body": "b", "reply_to": "", "key": key})
}

/// `body` with one field changed.
fn with(mut body: Value, field: &str, value: Value) -> Value {
    body[field] = value;
    body
}

async fn send_ok(r: &Rig, body: Value) -> Value {
    let (c, v) = post(r, TOKEN_A, "/send", body).await;
    assert_eq!(c, 200, "{v}");
    v
}

fn id(v: &Value) -> String {
    v["id"].as_str().unwrap_or_else(|| panic!("no id in {v}")).to_string()
}

// ---- the repeat ---------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_second_send_with_the_same_key_answers_the_first_id_and_stores_nothing() {
    let r = rig().await;
    let first = send_ok(&r, keyed("k1")).await;
    assert_eq!(first["key"], true, "the reply must say the key was honoured: {first}");
    assert!(first.get("repeat").is_none(), "the first send is not a repeat: {first}");
    let again = send_ok(&r, keyed("k1")).await;
    assert_eq!(id(&again), id(&first));
    assert_eq!((&again["key"], &again["repeat"]), (&json!(true), &json!(true)), "{again}");
    assert_eq!(again["pushed_to"], 0, "{again}");
    assert_eq!(log_of(&r, TOKEN_B, TO).await.len(), 1, "the repeat was stored");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_without_a_key_is_as_it_was() {
    let r = rig().await;
    let mut body = keyed("x");
    body.as_object_mut().unwrap().remove("key");
    let (a, b) = (send_ok(&r, body.clone()).await, send_ok(&r, body).await);
    assert_ne!(id(&a), id(&b));
    for v in [&a, &b] {
        assert!(v.get("key").is_none() && v.get("repeat").is_none(), "{v}");
    }
    assert_eq!(log_of(&r, TOKEN_B, TO).await.len(), 2);
}

/// The frame after the first is the next DIFFERENT message, so the repeat was never pushed.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_is_not_pushed_to_a_live_recipient() {
    let r = rig().await;
    let url = format!("{}/sub?addr={TO}&token={TOKEN_B}", r.base.replace("http://", "ws://")); // secret-gate: allow
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let first = send_ok(&r, keyed("k1")).await;
    assert_eq!(first["pushed_to"], 1, "{first}");
    send_ok(&r, keyed("k1")).await;
    let other = send_ok(&r, keyed("k2")).await;
    let mut got = Vec::new();
    while got.len() < 2 {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(20), ws.next())
            .await
            .expect("a frame within 20 s")
            .unwrap()
            .unwrap();
        let Ok(text) = frame.into_text() else { continue };
        let Ok(v) = serde_json::from_str::<Value>(&text) else { continue };
        if let Some(i) = v.get("id").and_then(|i| i.as_str()) {
            got.push(i.to_string());
        }
    }
    assert_eq!(got, [id(&first), id(&other)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_senders_may_use_the_same_key() {
    let r = rig().await;
    let mine = send_ok(&r, keyed("k")).await;
    let theirs = send_ok(&r, with(keyed("k"), "from", json!("machine-a/other"))).await;
    assert_ne!(id(&mine), id(&theirs));
    assert!(theirs.get("repeat").is_none(), "{theirs}");
}

#[tokio::test(flavor = "multi_thread")]
async fn sends_racing_on_one_key_store_one_message() {
    let r = Arc::new(rig().await);
    let mut tasks = Vec::new();
    for _ in 0..12 {
        let r = r.clone();
        tasks.push(tokio::spawn(async move { id(&send_ok(&r, keyed("race")).await) }));
    }
    let mut ids = Vec::new();
    for t in tasks {
        ids.push(t.await.unwrap());
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 1, "{ids:?}");
    assert_eq!(log_of(&r, TOKEN_B, TO).await.len(), 1);
}

// ---- same key, other content ---------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn the_same_key_with_different_content_is_a_409_naming_the_first_id() {
    let r = rig().await;
    let first = id(&send_ok(&r, keyed("k")).await);
    for (field, value) in [
        ("to", json!("machine-b/elsewhere")),
        ("kind", json!("fyi")),
        ("subject", json!("t")),
        ("body", json!("other")),
        ("reply_to", json!("20200101T000000000-000000001")),
        ("receipt", json!(true)),
    ] {
        let (c, v) = post(&r, TOKEN_A, "/send", with(keyed("k"), field, value)).await;
        assert_eq!(c, 409, "a changed {field}: {v}");
        assert!(v["error"].as_str().unwrap_or_default().contains(&first), "a changed {field}: {v}");
    }
    assert_eq!(log_of(&r, TOKEN_A, FROM).await.len(), 1, "a refused send was stored");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_is_empty_too_long_or_has_control_characters_is_a_400() {
    let r = rig().await;
    for bad in [String::new(), "k".repeat(201), "a\nb".into(), "a\u{0}".into()] {
        let (c, v) = post(&r, TOKEN_A, "/send", keyed(&bad)).await;
        assert_eq!(c, 400, "{bad:?}: {v}");
    }
    assert!(log_of(&r, TOKEN_A, FROM).await.is_empty());
    // Characters, not bytes: 200 of a two-byte letter is allowed.
    for good in ["k".repeat(200), "\u{e9}".repeat(200)] {
        assert_eq!(send_ok(&r, keyed(&good)).await["key"], true);
    }
}

// ---- whatever became of the first ---------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_after_the_ack_is_still_a_repeat_and_makes_no_second_receipt() {
    let r = rig().await;
    let body = with(keyed("k"), "receipt", json!(true));
    let first = send_ok(&r, body.clone()).await;
    assert_eq!(first["receipt"], true, "{first}");
    for round in 0..2 {
        let (c, v) = post(&r, TOKEN_B, "/ack", json!({"addr": TO, "up_to_id": id(&first)})).await;
        assert_eq!(c, 200, "{v}");
        let again = send_ok(&r, body.clone()).await;
        assert_eq!((id(&again), &again["repeat"]), (id(&first), &json!(true)), "round {round}");
        assert_eq!(again["receipt"], true, "the first one's receipt stands: {again}");
    }
    let receipts =
        log_of(&r, TOKEN_A, FROM).await.into_iter().filter(|m| m["kind"] == "receipt").count();
    assert_eq!(receipts, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_of_a_withdrawn_or_replaced_message_stores_nothing() {
    let r = rig().await;
    let gone = id(&send_ok(&r, keyed("w")).await);
    let (c, v) = post(&r, TOKEN_A, "/withdraw", json!({"from": FROM, "id": gone})).await;
    assert_eq!(c, 200, "{v}");
    let old = id(&send_ok(&r, keyed("r")).await);
    let mut new = with(keyed("r"), "replaces", json!(old));
    new.as_object_mut().unwrap().remove("key");
    let (c, v) = post(&r, TOKEN_A, "/replace", new).await;
    assert_eq!(c, 200, "{v}");
    let before = log_of(&r, TOKEN_A, FROM).await.len();
    for (key, first) in [("w", &gone), ("r", &old)] {
        let again = send_ok(&r, keyed(key)).await;
        assert_eq!((&id(&again), &again["repeat"]), (first, &json!(true)), "{key}: {again}");
    }
    assert_eq!(log_of(&r, TOKEN_A, FROM).await.len(), before);
}

/// The drain copies a message to the repo mailbox. The key stays with the original: the copy would
/// otherwise break the key's uniqueness, and deleting the original would not free it.
#[tokio::test(flavor = "multi_thread")]
async fn a_drained_message_keeps_its_key_and_the_copy_has_none() {
    let r = rig().await;
    let (session, repo) = ("machine-b/repo.aaaaaaaa", "machine-b/repo");
    for a in [session, repo] {
        let (c, v) = post(&r, TOKEN_B, "/register", json!({"addr": a})).await;
        assert_eq!(c, 200, "{v}");
    }
    let body = with(keyed("d"), "to", json!(session));
    let first = id(&send_ok(&r, body.clone()).await);
    {
        let s = r.state.store.lock().unwrap();
        let now = time::OffsetDateTime::now_utc();
        s.note_subscription(session, Some(repo)).unwrap();
        s.note_disconnect(session, now).unwrap();
        assert_eq!(s.drain_session(session, now).unwrap().len(), 1, "nothing was drained");
    }
    let again = send_ok(&r, body.clone()).await;
    assert_eq!((id(&again), &again["repeat"]), (first.clone(), &json!(true)));
    assert!(r.state.store.lock().unwrap().delete_message(&first).unwrap());
    let fresh = send_ok(&r, body).await;
    assert!(fresh.get("repeat").is_none(), "deleting the message must free its key: {fresh}");
    assert_ne!(id(&fresh), first);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_outlives_the_broker_process() {
    let r = rig().await;
    let first = id(&send_ok(&r, keyed("k")).await);
    let reopened = Store::open(r.dir.join("bus.db").to_str().unwrap()).unwrap();
    let state = AppState {
        store: Arc::new(Mutex::new(reopened)),
        hub: Arc::new(Hub::new()),
        auth: r.state.auth.clone(),
    };
    let later = Rig { base: listen(app(state.clone())).await, dir: r.dir.clone(), state, signing: r.signing.clone() };
    assert_eq!(id(&send_ok(&later, keyed("k")).await), first);
}

// ---- who may ask ----------------------------------------------------------------

/// The key is looked up only after the binding, so another machine cannot learn that a key exists.
#[tokio::test(flavor = "multi_thread")]
async fn another_machines_token_learns_nothing_about_a_senders_key() {
    let r = rig().await;
    let first = id(&send_ok(&r, keyed("k")).await);
    for body in [keyed("k"), keyed("unused"), with(keyed("k"), "body", json!("other"))] {
        let (c, v) = post(&r, TOKEN_B, "/send", body).await;
        assert_eq!(c, 403, "{v}");
        assert!(!v.to_string().contains(&first), "{v}");
    }
}

// ---- signed, version 2 -----------------------------------------------------------

/// A signature over the documented encoding, built here byte by byte. `version` 2 has the key
/// between `in_secs` and `signed_at`; version 1 has no place for it.
fn signed(key: &SigningKey, version: u8, send_key: &str, body: &str, at: i64) -> Value {
    let mut bytes = format!("agent-msg-bus signed request v{version}\0").into_bytes();
    let at_s = at.to_string();
    let mut parts = vec!["send", KEYED, TO, "request", "s", body, "", "0", "", "", ""];
    if version == 2 {
        parts.push(send_key);
    }
    parts.push(&at_s);
    for p in parts {
        bytes.extend_from_slice(&(p.len() as u32).to_be_bytes());
        bytes.extend_from_slice(p.as_bytes());
    }
    json!({"from": KEYED, "to": TO, "kind": "request", "subject": "s", "body": body, "key": send_key,
           "signed_at": at, "sig": sign::to_hex(&key.sign(&bytes).to_bytes())})
}

fn now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signed_keyed_send_verifies_over_version_2_and_a_retry_is_signed_afresh() {
    let r = rig().await;
    let at = now();
    let first = send_ok(&r, signed(&r.signing, 2, "k", "b", at)).await;
    assert_eq!(first["key"], true, "{first}");
    assert_eq!(log_of(&r, TOKEN_B, TO).await[0]["signed_by"], KEYED);
    let again = send_ok(&r, signed(&r.signing, 2, "k", "b", at + 1)).await;
    assert_eq!((id(&again), &again["repeat"]), (id(&first), &json!(true)));
    // The same signature a second time is a replay, key or no key.
    let (c, v) = post(&r, TOKEN_A, "/send", signed(&r.signing, 2, "k", "b", at)).await;
    assert_eq!(c, 403, "{v}");
    assert!(v["error"].as_str().unwrap_or_default().contains("already used"), "{v}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signature_that_does_not_cover_the_key_is_refused() {
    let r = rig().await;
    let (c, v) = post(&r, TOKEN_A, "/send", signed(&r.signing, 1, "k", "b", now())).await;
    assert_eq!(c, 403, "a version 1 signature on a keyed send: {v}");
    let moved = with(signed(&r.signing, 2, "k", "b", now()), "key", json!("k2"));
    let (c, v) = post(&r, TOKEN_A, "/send", moved).await;
    assert_eq!(c, 403, "a key changed after signing: {v}");
    let mut dropped = signed(&r.signing, 2, "k", "b", now());
    dropped.as_object_mut().unwrap().remove("key");
    let (c, v) = post(&r, TOKEN_A, "/send", dropped).await;
    assert_eq!(c, 403, "a key removed after signing: {v}");
    assert!(log_of(&r, TOKEN_B, TO).await.is_empty());
}

// ---- the client -------------------------------------------------------------------

async fn cli(base: &str, home: PathBuf, args: &[&str]) -> std::process::Output {
    let base = base.to_string();
    let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"))
            .args(["--url", &base, "--token", TOKEN_A])
            .args(&args)
            .current_dir(&home)
            .env("USERPROFILE", &home)
            .env("HOME", &home)
            .env_remove("AMB_SIGN_KEY")
            .output()
            .unwrap()
    })
    .await
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).trim().to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_client_prints_the_first_id_for_a_repeat_and_says_it_was_one() {
    let r = rig().await;
    let args = ["send", "--from", FROM, "--to", TO, "--subject", "s", "--key", "k"];
    let a = cli(&r.base, r.dir.join("home"), &args).await;
    assert!(a.status.success(), "{}", text(&a.stderr));
    let b = cli(&r.base, r.dir.join("home"), &args).await;
    assert!(b.status.success(), "{}", text(&b.stderr));
    assert_eq!(text(&a.stdout), text(&b.stdout));
    assert!(!text(&a.stdout).is_empty());
    assert!(text(&b.stderr).contains("repeat"), "the sender is not told: {}", text(&b.stderr));
}

/// Once only: a signature carries its time in whole seconds, so an identical signed send within the
/// same second is the same signature, and a replay. `a_signed_keyed_send_verifies...` repeats one.
#[tokio::test(flavor = "multi_thread")]
async fn the_client_signs_the_key_it_sends() {
    let r = rig().await;
    let file = r.dir.join("private");
    std::fs::write(&file, sign::to_hex(&r.signing.to_bytes())).unwrap();
    let args = ["--sign-key", file.to_str().unwrap(), "send", "--from", KEYED, "--to", TO, "--subject", "s", "--key", "k"];
    let o = cli(&r.base, r.dir.join("home"), &args).await;
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert_eq!(log_of(&r, TOKEN_B, TO).await[0]["signed_by"], KEYED);
}

/// An older broker ignores the field and stores a second copy, saying nothing. Its reply lacks
/// `key: true`, and that must fail the command, or the caller relies on a guard that is not there.
#[tokio::test(flavor = "multi_thread")]
async fn the_client_fails_when_the_broker_does_not_honour_the_key() {
    let r = rig().await;
    let old = listen(
        axum::Router::new()
            // The body is read before the answer, or closing on it can abort the client's connection.
            .route("/send", axum::routing::post(|_: axum::body::Bytes| async { axum::Json(json!({"id": "x", "pushed_to": 0})) }))
            .route("/peers", axum::routing::get(|| async { axum::Json(json!({"live": [], "known": []})) })),
    )
    .await;
    let send = ["send", "--from", FROM, "--to", TO, "--subject", "s"];
    let plain = cli(&old, r.dir.join("home"), &send).await;
    assert!(plain.status.success(), "a send with no key must still work: {}", text(&plain.stderr));
    let o = cli(&old, r.dir.join("home"), &[&send[..], &["--key", "k"]].concat()).await;
    let e = text(&o.stderr);
    assert!(!o.status.success(), "{e}");
    assert!(e.contains("key") && e.contains("may have been stored"), "{e}");
}
