//! Signed senders through a real broker over a real socket, and through the real binary.
//!
//! The encoding and the verifier are unit-tested in `src/sign.rs`. These pin what only the wire
//! shows: which request is marked, what each refusal travels as, that a replacement never inherits
//! the mark, and that the keys come from the operator's file alone. Every key here is made when
//! the test runs; none is committed.

mod common;

use agent_msg_bus::hub::{Auth, Binding, Hub};
use agent_msg_bus::server::{app, AppState};
use agent_msg_bus::sign::{self, Fields, Signers};
use agent_msg_bus::store::Store;
use ed25519_dalek::SigningKey;
use std::path::PathBuf;
use std::process::Output;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

const TOKEN: &str = "signed-test-token"; // secret-gate: allow
const KEYED: &str = "machine-a/relay";
const PLAIN: &str = "machine-a/plain";
const RECIPIENT: &str = "machine-a/r";
static N: AtomicU32 = AtomicU32::new(0);

struct Broker {
    base: String,
    dir: PathBuf,
    state: AppState,
    key: SigningKey,
}

/// A broker that holds `KEYED`'s public key. The matching private key is returned in `key`.
async fn broker() -> Broker {
    let key = sign::new_key().unwrap();
    broker_with(Some(&key)).await
}

async fn broker_with(keyed: Option<&SigningKey>) -> Broker {
    let n = N.fetch_add(1, Ordering::SeqCst);
    let dir = common::scratch(&format!("amb-signed-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir); // never inherit an earlier run's files
    std::fs::create_dir_all(dir.join("home")).unwrap();
    let tokens = dir.join("tokens.json");
    std::fs::write(&tokens, format!(r#"{{"machine-a":"{TOKEN}"}}"#)).unwrap();
    let mut auth = Auth::from_file(tokens.to_str().unwrap()).unwrap().with_binding(Binding::Enforce);
    let key = keyed.cloned().unwrap_or_else(|| sign::new_key().unwrap());
    if keyed.is_some() {
        let keys = dir.join("keys.json");
        std::fs::write(&keys, format!(r#"{{"{KEYED}":"{}"}}"#, sign::public_hex(&key))).unwrap();
        auth = auth.with_signers(Signers::from_file(keys.to_str().unwrap()).unwrap());
    }
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(auth),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let served = state.clone();
    tokio::spawn(async move {
        axum::serve(listener, app(served)).await.unwrap();
    });
    let b = Broker { base: format!("http://127.0.0.1:{port}"), dir, state, key };
    // The recipient exists, so its unread view can be asked.
    let (c, v) = post(&b, "/register", serde_json::json!({"addr": RECIPIENT, "machine": "machine-a"})).await;
    assert_eq!(c, 200, "{v}");
    b
}

async fn blocking<F, R>(f: F) -> R
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    tokio::task::spawn_blocking(f).await.unwrap()
}

fn reply(resp: Result<ureq::Response, ureq::Error>) -> (u16, serde_json::Value) {
    let (code, text) = match resp {
        Ok(r) => (r.status(), r.into_string().unwrap()),
        Err(ureq::Error::Status(c, r)) => (c, r.into_string().unwrap()),
        Err(e) => panic!("transport error: {e}"),
    };
    (code, serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text)))
}

async fn post(b: &Broker, path: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
    let (url, auth) = (format!("{}{}", b.base, path), format!("Bearer {TOKEN}"));
    blocking(move || reply(ureq::post(&url).set("Authorization", &auth).send_json(body))).await
}

async fn get(b: &Broker, path: &str) -> (u16, serde_json::Value) {
    let (url, auth) = (format!("{}{}", b.base, path), format!("Bearer {TOKEN}"));
    blocking(move || reply(ureq::get(&url).set("Authorization", &auth).call())).await
}

fn now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

/// A `/send` body from `from`, signed with `key` at `at`.
fn signed_send(key: &SigningKey, from: &str, subject: &str, body: &str, at: i64) -> serde_json::Value {
    let f = Fields { route: "send", from, to: RECIPIENT, kind: "request", subject, body, ..Default::default() };
    serde_json::json!({
        "from": from, "to": RECIPIENT, "kind": "request", "subject": subject, "body": body,
        "signed_at": at, "sig": sign::sign(key, &f, at)
    })
}

fn unsigned_send(from: &str, subject: &str) -> serde_json::Value {
    serde_json::json!({"from": from, "to": RECIPIENT, "kind": "request", "subject": subject, "body": "b"})
}

async fn log(b: &Broker) -> Vec<serde_json::Value> {
    let (c, v) = get(b, &format!("/messages?addr={RECIPIENT}&limit=50")).await;
    assert_eq!(c, 200, "{v}");
    v["messages"].as_array().unwrap().clone()
}

fn error_of(v: &serde_json::Value) -> String {
    v["error"].as_str().unwrap_or_default().to_string()
}

// ---- send ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_valid_signature_marks_the_stored_message_with_the_address() {
    let b = broker().await;
    let (c, v) = post(&b, "/send", signed_send(&b.key, KEYED, "s", "b", now())).await;
    assert_eq!(c, 200, "{v}");
    let m = &log(&b).await[0];
    assert_eq!(m["signed_by"], KEYED, "{m}");
    let (_, unread) = get(&b, &format!("/messages?addr={RECIPIENT}&unread=1")).await;
    assert_eq!(unread["messages"][0]["signed_by"], KEYED, "unread view too: {unread}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsigned_message_from_an_address_with_no_key_carries_no_signed_by_field() {
    let b = broker().await;
    let (c, v) = post(&b, "/send", unsigned_send(PLAIN, "s")).await;
    assert_eq!(c, 200, "{v}");
    let m = &log(&b).await[0];
    assert!(m.get("signed_by").is_none(), "an existing reader must see the shape it always did: {m}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signature_by_the_wrong_key_is_refused_403_and_nothing_is_stored() {
    let b = broker().await;
    let other = sign::new_key().unwrap();
    let (c, v) = post(&b, "/send", signed_send(&other, KEYED, "s", "b", now())).await;
    assert_eq!(c, 403, "{v}");
    assert!(error_of(&v).contains("does not verify"), "{v}");
    assert!(log(&b).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_changed_after_signing_is_refused() {
    let b = broker().await;
    let mut req = signed_send(&b.key, KEYED, "s", "b", now());
    req["body"] = "something else".into();
    let (c, v) = post(&b, "/send", req).await;
    assert_eq!(c, 403, "{v}");
    for (field, value) in [("to", "machine-a/elsewhere"), ("kind", "fyi"), ("subject", "t"), ("reply_to", "x")] {
        let mut req = signed_send(&b.key, KEYED, "s", "b", now() + 1);
        req[field] = value.into();
        let (c, v) = post(&b, "/send", req).await;
        assert_eq!(c, 403, "changing {field} must not verify: {v}");
    }
    let mut req = signed_send(&b.key, KEYED, "s", "b", now());
    req["receipt"] = true.into();
    let (c, v) = post(&b, "/send", req).await;
    assert_eq!(c, 403, "adding a receipt request after signing must not verify: {v}");
    assert!(log(&b).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timestamp_outside_the_window_is_refused_whichever_way() {
    let b = broker().await;
    for at in [now() - 3600, now() + 3600] {
        let (c, v) = post(&b, "/send", signed_send(&b.key, KEYED, "s", "b", at)).await;
        assert_eq!(c, 403, "{v}");
        assert!(error_of(&v).contains("clock"), "{v}");
    }
    assert!(log(&b).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_captured_request_cannot_be_replayed() {
    let b = broker().await;
    let req = signed_send(&b.key, KEYED, "s", "b", now());
    let (c, v) = post(&b, "/send", req.clone()).await;
    assert_eq!(c, 200, "{v}");
    let (c, v) = post(&b, "/send", req).await;
    assert_eq!(c, 403, "{v}");
    assert!(error_of(&v).contains("already used"), "{v}");
    assert_eq!(log(&b).await.len(), 1, "the replay stored nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signature_for_an_address_with_no_key_is_refused_naming_it() {
    let b = broker().await;
    let (c, v) = post(&b, "/send", signed_send(&b.key, PLAIN, "s", "b", now())).await;
    assert_eq!(c, 403, "{v}");
    assert!(error_of(&v).contains(PLAIN), "{v}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signature_without_its_timestamp_or_the_reverse_is_a_bad_request() {
    let b = broker().await;
    let mut req = signed_send(&b.key, KEYED, "s", "b", now());
    req.as_object_mut().unwrap().remove("signed_at");
    let (c, v) = post(&b, "/send", req).await;
    assert_eq!(c, 400, "{v}");
    let mut req = signed_send(&b.key, KEYED, "s", "b", now());
    req.as_object_mut().unwrap().remove("sig");
    let (c, v) = post(&b, "/send", req).await;
    assert_eq!(c, 400, "{v}");
}

/// D53 (a), decided 13 Dec 2026: unsigned mail claiming a keyed address is refused with a 403
/// naming the fix, and nothing is stored. This used to assert the old behaviour (stored unmarked);
/// that is the one existing test changed on purpose.
#[tokio::test(flavor = "multi_thread")]
async fn d53_an_unsigned_message_from_a_keyed_address_is_refused_and_not_stored() {
    let b = broker().await;
    let (c, v) = post(&b, "/send", unsigned_send(KEYED, "s")).await;
    assert_eq!(c, 403, "{v}");
    let e = error_of(&v);
    assert!(e.contains(KEYED) && e.contains("--sign-key") && e.contains("AMB_SIGN_KEY"), "{e}");
    assert!(log(&b).await.is_empty(), "a refused request stored nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn d53_an_unsigned_message_from_an_unkeyed_address_is_still_accepted_unmarked() {
    let b = broker().await;
    let (c, v) = post(&b, "/send", unsigned_send(PLAIN, "s")).await;
    assert_eq!(c, 200, "{v}");
    let m = &log(&b).await[0];
    assert!(m.get("signed_by").is_none(), "{m}");
}

#[tokio::test(flavor = "multi_thread")]
async fn d53_a_signed_message_from_a_keyed_address_is_accepted_with_signed_by() {
    let b = broker().await;
    let (c, v) = post(&b, "/send", signed_send(&b.key, KEYED, "s", "b", now())).await;
    assert_eq!(c, 200, "{v}");
    assert_eq!(log(&b).await[0]["signed_by"], KEYED);
}

#[tokio::test(flavor = "multi_thread")]
async fn d53_unsigned_replace_withdraw_and_timer_for_a_keyed_address_are_refused() {
    let b = broker().await;
    let (c, v) = post(&b, "/send", signed_send(&b.key, KEYED, "one", "b", now())).await;
    assert_eq!(c, 200, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    let (c, v) = post(&b, "/withdraw", serde_json::json!({"from": KEYED, "id": id})).await;
    assert_eq!(c, 403, "{v}");
    let (c, v) = post(
        &b,
        "/replace",
        serde_json::json!({"from": KEYED, "to": RECIPIENT, "kind": "request", "subject": "two", "body": "b", "replaces": id}),
    )
    .await;
    assert_eq!(c, 403, "{v}");
    let (c, v) = post(
        &b,
        "/timer",
        serde_json::json!({"from": KEYED, "to": RECIPIENT, "kind": "request", "subject": "t", "body": "b", "in_secs": 5}),
    )
    .await;
    assert_eq!(c, 403, "{v}");
    let msgs = log(&b).await;
    assert_eq!(msgs.len(), 1, "{msgs:?}");
    assert!(msgs[0].get("withdrawn_at").is_none());
}

/// Sets a signed timer for `KEYED` and returns its id.
async fn held_timer(b: &Broker) -> String {
    let at = now();
    let f = Fields {
        route: "timer", from: KEYED, to: RECIPIENT, kind: "request", subject: "s", body: "b",
        in_secs: "3600", ..Default::default()
    };
    let (c, v) = post(
        b,
        "/timer",
        serde_json::json!({"from": KEYED, "to": RECIPIENT, "kind": "request", "subject": "s",
                           "body": "b", "in_secs": 3600, "signed_at": at, "sig": sign::sign(&b.key, &f, at)}),
    )
    .await;
    assert_eq!(c, 200, "{v}");
    v["id"].as_str().unwrap().to_string()
}

async fn pending_timers(b: &Broker) -> usize {
    let (c, v) = get(b, &format!("/timers?addr={KEYED}")).await;
    assert_eq!(c, 200, "{v}");
    v["timers"].as_array().unwrap().len()
}

fn signed_cancel(key: &SigningKey, id: &str, at: i64) -> serde_json::Value {
    let f = Fields { route: "timer/cancel", from: KEYED, target: id, ..Default::default() };
    serde_json::json!({"addr": KEYED, "id": id, "signed_at": at, "sig": sign::sign(key, &f, at)})
}

#[tokio::test(flavor = "multi_thread")]
async fn d53_an_unsigned_timer_cancel_for_a_keyed_address_is_refused_and_the_timer_stays() {
    let b = broker().await;
    let id = held_timer(&b).await;
    let (c, v) = post(&b, "/timer/cancel", serde_json::json!({"addr": KEYED, "id": id})).await;
    assert_eq!(c, 403, "{v}");
    assert!(error_of(&v).contains("--sign-key"), "{v}");
    assert_eq!(pending_timers(&b).await, 1, "the timer is still pending");
    // a signature made for another route is not a cancel
    let (c, v) = post(&b, "/timer/cancel", signed_cancel(&sign::new_key().unwrap(), &id, now())).await;
    assert_eq!(c, 403, "{v}");
    assert_eq!(pending_timers(&b).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn d53_a_signed_timer_cancel_for_a_keyed_address_cancels_it() {
    let b = broker().await;
    let id = held_timer(&b).await;
    let (c, v) = post(&b, "/timer/cancel", signed_cancel(&b.key, &id, now())).await;
    assert_eq!(c, 200, "{v}");
    assert_eq!(pending_timers(&b).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timer_cancel_for_an_unkeyed_address_needs_no_signature() {
    let b = broker().await;
    let (c, v) = post(
        &b,
        "/timer",
        serde_json::json!({"from": PLAIN, "to": RECIPIENT, "kind": "request", "subject": "s", "body": "b", "in_secs": 3600}),
    )
    .await;
    assert_eq!(c, 200, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    let (c, v) = post(&b, "/timer/cancel", serde_json::json!({"addr": PLAIN, "id": id})).await;
    assert_eq!(c, 200, "{v}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signature_made_for_send_does_not_work_as_a_timer_or_a_withdraw() {
    let b = broker().await;
    let at = now();
    let mut as_timer = signed_send(&b.key, KEYED, "s", "b", at);
    as_timer["in_secs"] = 60.into();
    let (c, v) = post(&b, "/timer", as_timer).await;
    assert_eq!(c, 403, "{v}");
    let (c, v) = post(&b, "/send", signed_send(&b.key, KEYED, "s", "b", at + 1)).await;
    assert_eq!(c, 200, "{v}");
    let id = v["id"].as_str().unwrap().to_string();
    let f = Fields { route: "send", from: KEYED, target: &id, ..Default::default() };
    let (c, v) = post(
        &b,
        "/withdraw",
        serde_json::json!({"from": KEYED, "id": id, "signed_at": at, "sig": sign::sign(&b.key, &f, at)}),
    )
    .await;
    assert_eq!(c, 403, "{v}");
}

// ---- replace and withdraw -------------------------------------------------------

fn signed_replace(key: &SigningKey, old: &str, subject: &str, at: i64) -> serde_json::Value {
    let f = Fields {
        route: "replace",
        from: KEYED,
        to: RECIPIENT,
        kind: "request",
        subject,
        body: "b",
        target: old,
        ..Default::default()
    };
    serde_json::json!({
        "from": KEYED, "to": RECIPIENT, "kind": "request", "subject": subject, "body": "b",
        "replaces": old, "signed_at": at, "sig": sign::sign(key, &f, at)
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signed_replacement_is_marked_and_verified_afresh() {
    let b = broker().await;
    let (_, v) = post(&b, "/send", signed_send(&b.key, KEYED, "first", "b", now())).await;
    let old = v["id"].as_str().unwrap().to_string();

    let bad = sign::new_key().unwrap();
    let (c, v) = post(&b, "/replace", signed_replace(&bad, &old, "second", now())).await;
    assert_eq!(c, 403, "{v}");

    let (c, v) = post(&b, "/replace", signed_replace(&b.key, &old, "second", now())).await;
    assert_eq!(c, 200, "{v}");
    let msgs = log(&b).await;
    let new = msgs.iter().find(|m| m["subject"] == "second").unwrap();
    assert_eq!(new["signed_by"], KEYED, "{new}");
    assert_eq!(new["replaces"], old.as_str());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_never_inherits_the_mark_of_what_it_replaces() {
    let b = broker().await;
    let (_, v) = post(&b, "/send", signed_send(&b.key, KEYED, "first", "b", now())).await;
    let old = v["id"].as_str().unwrap().to_string();
    let (c, v) = post(
        &b,
        "/replace",
        serde_json::json!({"from": KEYED, "to": RECIPIENT, "kind": "request", "subject": "second",
                           "body": "b", "replaces": old}),
    )
    .await;
    // D53 (a): an unsigned replacement for a keyed address is refused outright, so it can never
    // be stored looking like (or without) what it replaces. Was: stored unmarked.
    assert_eq!(c, 403, "{v}");
    let msgs = log(&b).await;
    assert_eq!(msgs.len(), 1, "{msgs:?}");
    assert_eq!(msgs[0]["subject"], "first");
    assert_eq!(msgs[0]["signed_by"], KEYED, "what was not replaced keeps what it had");
    assert!(msgs[0].get("withdrawn_at").is_none(), "the refused replace withdrew nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_withdraw_for_a_keyed_address_is_verified_when_signed() {
    let b = broker().await;
    let (_, v) = post(&b, "/send", signed_send(&b.key, KEYED, "first", "b", now())).await;
    let id = v["id"].as_str().unwrap().to_string();
    let withdraw = |key: &SigningKey, at: i64| {
        let f = Fields { route: "withdraw", from: KEYED, target: &id, ..Default::default() };
        serde_json::json!({"from": KEYED, "id": id, "signed_at": at, "sig": sign::sign(key, &f, at)})
    };
    let bad = sign::new_key().unwrap();
    let (c, v) = post(&b, "/withdraw", withdraw(&bad, now())).await;
    assert_eq!(c, 403, "{v}");
    assert!(log(&b).await[0].get("withdrawn_at").is_none(), "a refused withdraw changed nothing");
    let (c, v) = post(&b, "/withdraw", withdraw(&b.key, now())).await;
    assert_eq!(c, 200, "{v}");
    assert!(log(&b).await[0].get("withdrawn_at").is_some());
}

// ---- timers ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_signed_timer_fires_as_a_marked_message_and_a_bad_one_is_refused() {
    let b = broker().await;
    let timer = |key: &SigningKey, at: i64| {
        let f = Fields {
            route: "timer",
            from: KEYED,
            to: RECIPIENT,
            kind: "request",
            subject: "later",
            body: "b",
            in_secs: "5",
            ..Default::default()
        };
        serde_json::json!({"from": KEYED, "to": RECIPIENT, "kind": "request", "subject": "later",
                           "body": "b", "in_secs": 5, "signed_at": at, "sig": sign::sign(key, &f, at)})
    };
    let bad = sign::new_key().unwrap();
    let (c, v) = post(&b, "/timer", timer(&bad, now())).await;
    assert_eq!(c, 403, "{v}");
    let (c, v) = post(&b, "/timer", timer(&b.key, now())).await;
    assert_eq!(c, 200, "{v}");

    let fired = agent_msg_bus::server::fire_timers(&b.state, time::OffsetDateTime::now_utc() + time::Duration::seconds(60));
    assert_eq!(fired, 1);
    let m = &log(&b).await[0];
    assert_eq!(m["signed_by"], KEYED, "{m}");
}

// ---- keys come from the operator's file only -----------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn nothing_on_the_wire_can_install_a_key() {
    let b = broker_with(None).await;
    let mine = sign::new_key().unwrap();
    let (c, _) = post(
        &b,
        "/register",
        serde_json::json!({"addr": KEYED, "machine": "machine-a", "public_key": sign::public_hex(&mine)}),
    )
    .await;
    assert_eq!(c, 200, "register ignores a field it does not know");
    let (c, v) = post(&b, "/send", signed_send(&mine, KEYED, "s", "b", now())).await;
    assert_eq!(c, 403, "a broker started with no keys file holds no key: {v}");
}

// ---- the real binary ------------------------------------------------------------

async fn cli(b: &Broker, args: &[&str]) -> Output {
    let (base, home) = (b.base.clone(), b.dir.join("home"));
    let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"))
            .args(["--url", &base, "--token", TOKEN])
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

fn out(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).to_string()
}

fn err(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).to_string()
}

/// `key new` writes a private key to `path` and prints the public half, as the human would run it.
async fn key_new(b: &Broker, name: &str) -> (String, String) {
    let path = b.dir.join(name).to_string_lossy().to_string();
    let o = cli(b, &["key", "new", "--out", &path]).await;
    assert!(o.status.success(), "{}", err(&o));
    (path, out(&o).trim().to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn key_new_writes_a_private_key_prints_the_public_one_and_never_overwrites() {
    let b = broker_with(None).await;
    let (path, public) = key_new(&b, "mine.key").await;
    assert_eq!(public.len(), 64, "{public}");
    let loaded = sign::load_key(&path).unwrap();
    assert_eq!(sign::public_hex(&loaded), public);
    let again = cli(&b, &["key", "new", "--out", &path]).await;
    assert!(!again.status.success(), "must not overwrite a key");
    assert_eq!(sign::public_hex(&sign::load_key(&path).unwrap()), public, "the key is untouched");
    let shown = cli(&b, &["key", "public", &path]).await;
    assert_eq!(out(&shown).trim(), public);
}

#[tokio::test(flavor = "multi_thread")]
async fn send_with_a_sign_key_is_marked_and_read_says_verified() {
    let b = broker().await;
    let path = b.dir.join("relay.key");
    std::fs::write(&path, format!("{}\n", sign::to_hex(&b.key.to_bytes()))).unwrap();
    let path = path.to_string_lossy().to_string();

    let o = cli(&b, &["--sign-key", &path, "send", "--from", KEYED, "--to", RECIPIENT, "--subject", "hello", "--body", "x"]).await;
    assert!(o.status.success(), "{}", err(&o));
    let o = cli(&b, &["read", RECIPIENT]).await;
    assert!(out(&o).contains("verified"), "{}", out(&o));
    let o = cli(&b, &["read", RECIPIENT, "--unread", "--json"]).await;
    let v: serde_json::Value = serde_json::from_str(&out(&o)).unwrap();
    assert_eq!(v["messages"][0]["signed_by"], KEYED, "{v}");

    // the same key under an address the broker holds no key for is refused, and says why
    let o = cli(&b, &["--sign-key", &path, "send", "--from", PLAIN, "--to", RECIPIENT, "--subject", "x"]).await;
    assert!(!o.status.success());
    assert!(err(&o).contains("no public key"), "{}", err(&o));

    // a different private key for the keyed address is refused
    let (other, _) = key_new(&b, "other").await;
    let o = cli(&b, &["--sign-key", &other, "send", "--from", KEYED, "--to", RECIPIENT, "--subject", "x"]).await;
    assert!(!o.status.success());
    assert!(err(&o).contains("403"), "{}", err(&o));

    // replace, withdraw and a held send are signed too
    let id = out(&cli(&b, &["--sign-key", &path, "send", "--from", KEYED, "--to", RECIPIENT, "--subject", "one"]).await).trim().to_string();
    let o = cli(&b, &["--sign-key", &path, "send", "--from", KEYED, "--to", RECIPIENT, "--subject", "two", "--replaces", &id]).await;
    assert!(o.status.success(), "{}", err(&o));
    let new_id = out(&o).trim().to_string();
    let o = cli(&b, &["--sign-key", &other, "withdraw", &new_id, "--from", KEYED]).await;
    assert!(!o.status.success(), "a withdraw signed with the wrong key must fail");
    let o = cli(&b, &["--sign-key", &path, "withdraw", &new_id, "--from", KEYED]).await;
    assert!(o.status.success(), "{}", err(&o));
    let o = cli(&b, &["--sign-key", &path, "send", "--from", KEYED, "--to", RECIPIENT, "--subject", "later", "--in", "1h"]).await;
    assert!(o.status.success(), "{}", err(&o));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsigned_read_prints_no_verified_mark() {
    let b = broker().await;
    let o = cli(&b, &["send", "--from", PLAIN, "--to", RECIPIENT, "--subject", "hello"]).await;
    assert!(o.status.success(), "{}", err(&o));
    let o = cli(&b, &["read", RECIPIENT]).await;
    assert!(!out(&o).contains("verified"), "{}", out(&o));
}

#[tokio::test(flavor = "multi_thread")]
async fn serve_refuses_to_start_on_a_bad_keys_file_naming_the_address() {
    let b = broker_with(None).await;
    let keys = b.dir.join("badkeys.json");
    std::fs::write(&keys, r#"{"machine-a/oops":"nothex"}"#).unwrap();
    let tokens = b.dir.join("tokens.json");
    let (keys, tokens) = (keys.to_string_lossy().to_string(), tokens.to_string_lossy().to_string());
    let db = b.dir.join("serve.db").to_string_lossy().to_string();
    let o = blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"))
            .args(["serve", "--listen", "127.0.0.1:0", "--db", &db, "--tokens", &tokens, "--keys", &keys])
            .output()
            .unwrap()
    })
    .await;
    assert!(!o.status.success());
    assert!(err(&o).contains("machine-a/oops"), "{}", err(&o));
}

#[tokio::test(flavor = "multi_thread")]
async fn remind_cancel_with_a_sign_key_cancels_and_without_one_is_refused() {
    let b = broker().await;
    let path = b.dir.join("signer.key");
    std::fs::write(&path, format!("{}\n", sign::to_hex(&b.key.to_bytes()))).unwrap();
    let path = path.to_str().unwrap().to_string();
    let id = held_timer(&b).await;
    let o = cli(&b, &["remind", KEYED, "--cancel", &id]).await;
    assert!(!o.status.success(), "an unsigned cancel must fail");
    assert!(err(&o).contains("403"), "{}", err(&o));
    assert_eq!(pending_timers(&b).await, 1);
    let o = cli(&b, &["--sign-key", &path, "remind", KEYED, "--cancel", &id]).await;
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(pending_timers(&b).await, 0);
}
