//! Withdraw, replace, status and receipts through a real broker and the real binary.
//!
//! The store's rules are in `editable_store.rs`. These pin what only the wire shows: who the token
//! binding lets act for which address, the status each refusal travels as, the JSON a program
//! reads, and that nothing a sender takes back is still delivered.

mod common;

use agent_msg_bus::hub::{Auth, Binding, Hub};
use agent_msg_bus::server::{app, AppState};
use agent_msg_bus::store::Store;
use std::path::PathBuf;
use std::process::Output;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

const TOKEN_A: &str = "editable-test-token-a"; // secret-gate: allow
const TOKEN_B: &str = "editable-test-token-b"; // secret-gate: allow
static N: AtomicU32 = AtomicU32::new(0);

struct Broker {
    base: String,
    home: PathBuf,
}

async fn broker(mode: Binding) -> Broker {
    let n = N.fetch_add(1, Ordering::SeqCst);
    let dir = common::scratch(&format!("amb-editable-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir); // never inherit an earlier run's files
    let home = dir.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let tokens = dir.join("tokens.json");
    std::fs::write(&tokens, format!(r#"{{"machine-a":"{TOKEN_A}","machine-b":"{TOKEN_B}"}}"#)).unwrap();
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(Auth::from_file(tokens.to_str().unwrap()).unwrap().with_binding(mode)),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app(state)).await.unwrap();
    });
    Broker { base: format!("http://127.0.0.1:{port}"), home }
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

async fn post(b: &Broker, token: &str, path: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
    let (url, auth) = (format!("{}{}", b.base, path), format!("Bearer {token}"));
    blocking(move || reply(ureq::post(&url).set("Authorization", &auth).send_json(body))).await
}

async fn get(b: &Broker, token: &str, path: &str) -> (u16, serde_json::Value) {
    let (url, auth) = (format!("{}{}", b.base, path), format!("Bearer {token}"));
    blocking(move || reply(ureq::get(&url).set("Authorization", &auth).call())).await
}

async fn register(b: &Broker, token: &str, addr: &str) {
    let machine = addr.split('/').next().unwrap();
    let (c, v) = post(b, token, "/register", serde_json::json!({"addr": addr, "machine": machine})).await;
    assert_eq!(c, 200, "{v}");
}

/// `machine-a/s` and `machine-a/r` registered, and one message from `s` to `r`; its id.
async fn one_sent(b: &Broker, kind: &str, receipt: bool) -> String {
    register(b, TOKEN_A, "machine-a/s").await;
    register(b, TOKEN_A, "machine-a/r").await;
    let (c, v) = post(
        b,
        TOKEN_A,
        "/send",
        serde_json::json!({"from": "machine-a/s", "to": "machine-a/r", "kind": kind,
                           "subject": "first", "body": "b", "receipt": receipt}),
    )
    .await;
    assert_eq!(c, 200, "{v}");
    v["id"].as_str().unwrap().to_string()
}

async fn unread(b: &Broker, addr: &str) -> Vec<serde_json::Value> {
    let (c, v) = get(b, TOKEN_A, &format!("/messages?addr={addr}&unread=1&limit=50")).await;
    assert_eq!(c, 200, "{v}");
    v["messages"].as_array().unwrap().clone()
}

async fn ack(b: &Broker, addr: &str, id: &str) {
    let (c, v) = post(b, TOKEN_A, "/ack", serde_json::json!({"addr": addr, "up_to_id": id})).await;
    assert_eq!(c, 200, "{v}");
}

async fn cli(b: &Broker, args: &[&str]) -> Output {
    let (base, home) = (b.base.clone(), b.home.clone());
    let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"))
            .args(["--url", &base, "--token", TOKEN_A])
            .args(&args)
            .current_dir(&home)
            .env("USERPROFILE", &home)
            .env("HOME", &home)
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

// ---- withdraw ------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawn_message_is_no_longer_unread_but_is_in_the_log_marked() {
    let b = broker(Binding::Enforce).await;
    let id = one_sent(&b, "fyi", false).await;
    assert_eq!(unread(&b, "machine-a/r").await.len(), 1, "precondition");

    let (c, v) = post(&b, TOKEN_A, "/withdraw", serde_json::json!({"from": "machine-a/s", "id": id})).await;
    assert_eq!(c, 200, "{v}");
    assert_eq!(v["withdrawn"], id.as_str());
    assert_eq!(v["already"], false);

    assert!(unread(&b, "machine-a/r").await.is_empty());
    let (_, log) = get(&b, TOKEN_A, "/messages?addr=machine-a/r").await;
    let m = &log["messages"][0];
    assert_eq!(m["id"], id.as_str(), "the row was deleted: {log}");
    assert!(m["withdrawn_at"].as_str().is_some_and(|t| !t.is_empty()), "not marked: {log}");
    let (_, peers) = get(&b, TOKEN_A, "/peers").await;
    let r = peers["known"].as_array().unwrap().iter().find(|p| p["addr"] == "machine-a/r").unwrap();
    assert_eq!(r["pending"], 0, "the peers count still includes it: {peers}");

    let (c, v) = post(&b, TOKEN_A, "/withdraw", serde_json::json!({"from": "machine-a/s", "id": id})).await;
    assert_eq!((c, &v["already"]), (200, &serde_json::json!(true)), "{v}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawn_message_no_longer_counts_as_waking_mail() {
    let b = broker(Binding::Enforce).await;
    let id = one_sent(&b, "request", false).await;
    let (_, p) = get(&b, TOKEN_A, "/pending?machine=machine-a").await;
    assert_eq!(p["addresses"].as_array().unwrap().len(), 1, "precondition: {p}");
    post(&b, TOKEN_A, "/withdraw", serde_json::json!({"from": "machine-a/s", "id": id})).await;
    let (_, p) = get(&b, TOKEN_A, "/pending?machine=machine-a").await;
    assert!(p["addresses"].as_array().unwrap().is_empty(), "a launcher would wake for it: {p}");
}

#[tokio::test(flavor = "multi_thread")]
async fn withdrawing_after_the_ack_is_a_409_and_changes_nothing() {
    let b = broker(Binding::Enforce).await;
    let id = one_sent(&b, "fyi", false).await;
    ack(&b, "machine-a/r", &id).await;
    let (c, v) = post(&b, TOKEN_A, "/withdraw", serde_json::json!({"from": "machine-a/s", "id": id})).await;
    assert_eq!(c, 409, "{v}");
    assert!(v["error"].as_str().unwrap().contains("already acked"), "{v}");
    let (_, log) = get(&b, TOKEN_A, "/messages?addr=machine-a/r").await;
    assert!(log["messages"][0].get("withdrawn_at").is_none(), "{log}");
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_but_the_sender_can_withdraw_and_the_token_must_cover_the_sender() {
    let b = broker(Binding::Enforce).await;
    let id = one_sent(&b, "fyi", false).await;
    register(&b, TOKEN_B, "machine-b/x").await;

    // The recipient, with its own machine's token.
    let (c, v) = post(&b, TOKEN_A, "/withdraw", serde_json::json!({"from": "machine-a/r", "id": id})).await;
    assert_eq!(c, 403, "{v}");
    assert!(v["error"].as_str().unwrap().contains("sent"), "{v}");
    // Another machine's token claiming to be the sender: the binding, as for /send.
    let (c, v) = post(&b, TOKEN_B, "/withdraw", serde_json::json!({"from": "machine-a/s", "id": id})).await;
    assert_eq!(c, 403, "{v}");
    let why = v["error"].as_str().unwrap();
    assert!(why.contains("machine-a") && why.contains("machine-b"), "does not name both machines: {v}");
    // Another machine's token as itself: not the sender.
    let (c, _) = post(&b, TOKEN_B, "/withdraw", serde_json::json!({"from": "machine-b/x", "id": id})).await;
    assert_eq!(c, 403);
    assert_eq!(unread(&b, "machine-a/r").await.len(), 1, "something withdrew it anyway");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_id_is_404_and_a_timer_id_is_refused_by_name() {
    let b = broker(Binding::Enforce).await;
    let (c, v) = post(
        &b,
        TOKEN_A,
        "/withdraw",
        serde_json::json!({"from": "machine-a/s", "id": "20260101T000000000-000000001"}),
    )
    .await;
    assert_eq!(c, 404, "{v}");
    let (c, v) = post(
        &b,
        TOKEN_A,
        "/withdraw",
        serde_json::json!({"from": "machine-a/s", "id": "t20260101T000000000-000000001"}),
    )
    .await;
    assert_eq!(c, 400, "{v}");
    assert!(v["error"].as_str().unwrap().contains("timer"), "{v}");
}

// ---- replace -------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_is_the_one_unread_and_says_what_it_replaces() {
    let b = broker(Binding::Enforce).await;
    let old = one_sent(&b, "request", false).await;
    let (c, v) = post(
        &b,
        TOKEN_A,
        "/replace",
        serde_json::json!({"from": "machine-a/s", "to": "machine-a/r", "kind": "request",
                           "subject": "second", "body": "b2", "replaces": old}),
    )
    .await;
    assert_eq!(c, 200, "{v}");
    let new = v["id"].as_str().unwrap();
    assert_eq!(v["replaces"], old.as_str());

    let pending = unread(&b, "machine-a/r").await;
    assert_eq!(pending.len(), 1, "unread count: {pending:?}");
    assert_eq!(pending[0]["id"], new);
    assert_eq!(pending[0]["replaces"], old.as_str());
    assert_eq!(pending[0]["subject"], "second");
    let (_, log) = get(&b, TOKEN_A, "/messages?addr=machine-a/r").await;
    assert_eq!(log["messages"].as_array().unwrap().len(), 2, "{log}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_to_another_recipient_or_after_the_ack_or_by_another_sender_is_refused() {
    let b = broker(Binding::Enforce).await;
    let old = one_sent(&b, "fyi", false).await;
    register(&b, TOKEN_A, "machine-a/other").await;
    let body = |from: &str, to: &str| {
        serde_json::json!({"from": from, "to": to, "kind": "fyi", "subject": "n", "replaces": old})
    };
    let (c, v) = post(&b, TOKEN_A, "/replace", body("machine-a/s", "machine-a/other")).await;
    assert_eq!(c, 400, "{v}");
    let (c, v) = post(&b, TOKEN_A, "/replace", body("machine-a/other", "machine-a/r")).await;
    assert_eq!(c, 403, "{v}");
    let (c, v) = post(&b, TOKEN_B, "/replace", body("machine-a/s", "machine-a/r")).await;
    assert_eq!(c, 403, "binding: {v}");
    assert_eq!(unread(&b, "machine-a/r").await.len(), 1, "a refusal changed the mailbox");

    ack(&b, "machine-a/r", &old).await;
    let (c, v) = post(&b, TOKEN_A, "/replace", body("machine-a/s", "machine-a/r")).await;
    assert_eq!(c, 409, "{v}");
    let (_, log) = get(&b, TOKEN_A, "/messages?addr=machine-a/r").await;
    assert_eq!(log["messages"].as_array().unwrap().len(), 1, "a refused replacement was stored: {log}");
}

// ---- status --------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn status_answers_the_sender_with_one_state() {
    let b = broker(Binding::Enforce).await;
    let id = one_sent(&b, "fyi", false).await;
    let q = |id: &str, from: &str| format!("/status?id={id}&from={from}");

    let (c, v) = get(&b, TOKEN_A, &q(&id, "machine-a/s")).await;
    assert_eq!((c, v["state"].as_str()), (200, Some("unread")), "{v}");
    assert_eq!(v["id"], id.as_str());
    assert!(v.get("replaced_by").is_none(), "{v}");

    let (_, r) = post(
        &b,
        TOKEN_A,
        "/replace",
        serde_json::json!({"from": "machine-a/s", "to": "machine-a/r", "subject": "n", "replaces": id}),
    )
    .await;
    let new = r["id"].as_str().unwrap().to_string();
    let (_, v) = get(&b, TOKEN_A, &q(&id, "machine-a/s")).await;
    assert_eq!((v["state"].as_str(), v["replaced_by"].as_str()), (Some("replaced"), Some(new.as_str())), "{v}");

    ack(&b, "machine-a/r", &new).await;
    let (_, v) = get(&b, TOKEN_A, &q(&new, "machine-a/s")).await;
    assert_eq!(v["state"], "acked", "{v}");

    // Not the sender's to ask, not an id, and not bound to the token.
    let (c, _) = get(&b, TOKEN_A, &q(&new, "machine-a/r")).await;
    assert_eq!(c, 403);
    let (c, _) = get(&b, TOKEN_A, &q("20260101T000000000-000000001", "machine-a/s")).await;
    assert_eq!(c, 404);
    let (c, v) = get(&b, TOKEN_B, &q(&new, "machine-a/s")).await;
    assert_eq!(c, 403, "binding: {v}");
}

// ---- receipt -------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_flagged_message_acked_sends_its_sender_one_receipt_of_kind_receipt() {
    let b = broker(Binding::Enforce).await;
    let id = one_sent(&b, "request", true).await;
    assert!(unread(&b, "machine-a/s").await.is_empty(), "a receipt before the ack");

    ack(&b, "machine-a/r", &id).await;
    ack(&b, "machine-a/r", &id).await;

    let got = unread(&b, "machine-a/s").await;
    assert_eq!(got.len(), 1, "exactly one receipt: {got:?}");
    assert_eq!(got[0]["kind"], "receipt");
    assert_eq!(got[0]["from"], "broker/receipt");
    assert!(got[0]["subject"].as_str().unwrap().contains(&id), "{got:?}");
    assert!(got[0]["body"].as_str().unwrap().contains("machine-a/r"), "{got:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_but_the_broker_can_send_as_the_receipt_address_or_as_kind_receipt() {
    // In warn mode the token binding lets a lot through, so the refusal must be the route's own.
    for mode in [Binding::Warn, Binding::Enforce] {
        let b = broker(mode).await;
        register(&b, TOKEN_A, "machine-a/r").await;
        for path in ["/send", "/timer"] {
            let mut body = serde_json::json!({"from": "broker/receipt", "to": "machine-a/r",
                                              "subject": "forged", "in_secs": 60});
            let (c, v) = post(&b, TOKEN_A, path, body.clone()).await;
            assert!(c == 403 || c == 400, "{path} from the receipt address: {c} {v}");
            assert!(v["error"].as_str().unwrap().contains("receipt"), "{path}: {v}");
            body["from"] = "machine-a/s".into();
            body["kind"] = "receipt".into();
            let (c, v) = post(&b, TOKEN_A, path, body).await;
            assert_eq!(c, 400, "{path} with kind receipt: {v}");
        }
        assert!(unread(&b, "machine-a/r").await.is_empty(), "a forged receipt was stored ({mode:?})");
    }
}

// ---- the command line ----------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn the_cli_withdraws_and_says_so_and_a_second_time_says_it_was_already() {
    let b = broker(Binding::Enforce).await;
    let id = one_sent(&b, "fyi", false).await;
    let o = cli(&b, &["withdraw", &id, "--from", "machine-a/s"]).await;
    assert!(o.status.success(), "{}{}", out(&o), err(&o));
    assert!(out(&o).contains(&format!("withdrew {id}")), "{}", out(&o));
    let o = cli(&b, &["withdraw", &id, "--from", "machine-a/s"]).await;
    assert!(o.status.success());
    assert!(out(&o).contains("already withdrawn"), "{}", out(&o));
    // The read log marks it.
    let o = cli(&b, &["read", "machine-a/r"]).await;
    assert!(out(&o).contains("WITHDRAWN"), "history does not mark it: {}", out(&o));
    let o = cli(&b, &["read", "machine-a/r", "--unread"]).await;
    assert!(out(&o).contains("nothing unread"), "{}", out(&o));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_cli_refusal_after_an_ack_is_a_failure_that_says_already_acked() {
    let b = broker(Binding::Enforce).await;
    let id = one_sent(&b, "fyi", false).await;
    ack(&b, "machine-a/r", &id).await;
    let o = cli(&b, &["withdraw", &id, "--from", "machine-a/s"]).await;
    assert!(!o.status.success(), "a refused withdrawal exited 0");
    assert!(err(&o).contains("already acked"), "{}", err(&o));
}

#[tokio::test(flavor = "multi_thread")]
async fn send_replaces_prints_the_new_id_and_read_shows_what_it_replaces() {
    let b = broker(Binding::Enforce).await;
    let old = one_sent(&b, "fyi", false).await;
    let o = cli(
        &b,
        &["send", "--from", "machine-a/s", "--to", "machine-a/r", "--subject", "second", "--replaces", &old],
    )
    .await;
    assert!(o.status.success(), "{}{}", out(&o), err(&o));
    let new = out(&o).trim().to_string();
    assert!(agent_msg_bus::store::is_message_id(&new), "stdout is not the bare new id: {new:?}");
    assert!(err(&o).contains(&old), "stderr does not say what was replaced: {}", err(&o));

    let o = cli(&b, &["read", "machine-a/r", "--unread"]).await;
    assert!(out(&o).contains(&format!("replaces {old}")), "{}", out(&o));
    let o = cli(&b, &["read", "machine-a/r", "--unread", "--json"]).await;
    let v: serde_json::Value = serde_json::from_str(&out(&o)).unwrap();
    assert_eq!(v["total"], 1, "{v}");
    assert_eq!(v["messages"][0]["replaces"], old.as_str(), "{v}");

    // Replacing to a different recipient is refused, and nothing is sent.
    let o = cli(
        &b,
        &["send", "--from", "machine-a/s", "--to", "machine-a/s2", "--subject", "x", "--replaces", &new],
    )
    .await;
    assert!(!o.status.success());
    assert!(err(&o).contains("same recipient"), "{}", err(&o));
}

#[tokio::test(flavor = "multi_thread")]
async fn status_json_gives_id_state_and_replaced_by_only_when_replaced() {
    let b = broker(Binding::Enforce).await;
    let old = one_sent(&b, "fyi", false).await;
    let o = cli(&b, &["status", &old, "--from", "machine-a/s", "--json"]).await;
    let v: serde_json::Value = serde_json::from_str(&out(&o)).unwrap_or_else(|e| panic!("{e}: {}{}", out(&o), err(&o)));
    assert_eq!(v, serde_json::json!({"id": old, "state": "unread"}));

    let o = cli(
        &b,
        &["send", "--from", "machine-a/s", "--to", "machine-a/r", "--subject", "second", "--replaces", &old],
    )
    .await;
    let new = out(&o).trim().to_string();
    let o = cli(&b, &["status", &old, "--from", "machine-a/s", "--json"]).await;
    let v: serde_json::Value = serde_json::from_str(&out(&o)).unwrap();
    assert_eq!(v, serde_json::json!({"id": old, "state": "replaced", "replaced_by": new}));

    // The plain form is one word, then the new id when there is one.
    let o = cli(&b, &["status", &old, "--from", "machine-a/s"]).await;
    assert_eq!(out(&o).trim(), format!("replaced by {new}"));
    let o = cli(&b, &["status", &new, "--from", "machine-a/s"]).await;
    assert_eq!(out(&o).trim(), "unread");
    ack(&b, "machine-a/r", &new).await;
    let o = cli(&b, &["status", &new, "--from", "machine-a/s", "--json"]).await;
    let v: serde_json::Value = serde_json::from_str(&out(&o)).unwrap();
    assert_eq!(v, serde_json::json!({"id": new, "state": "acked"}));
    let o = cli(&b, &["withdraw", &old, "--from", "machine-a/s"]).await;
    assert!(o.status.success(), "withdrawing what was replaced is a no-op, not an error");
}

#[tokio::test(flavor = "multi_thread")]
async fn send_receipt_asks_for_a_receipt() {
    let b = broker(Binding::Enforce).await;
    register(&b, TOKEN_A, "machine-a/s").await;
    register(&b, TOKEN_A, "machine-a/r").await;
    let o = cli(&b, &["send", "--from", "machine-a/s", "--to", "machine-a/r", "--subject", "x", "--receipt"]).await;
    assert!(o.status.success(), "{}{}", out(&o), err(&o));
    let id = out(&o).trim().to_string();
    ack(&b, "machine-a/r", &id).await;
    let o = cli(&b, &["read", "machine-a/s", "--unread", "--json"]).await;
    let v: serde_json::Value = serde_json::from_str(&out(&o)).unwrap();
    assert_eq!(v["messages"][0]["kind"], "receipt", "{v}");
    assert!(v["messages"][0]["subject"].as_str().unwrap().contains(&id), "{v}");
}

/// A client that never heard of these fields still reads the same JSON: they appear only when set.
#[tokio::test(flavor = "multi_thread")]
async fn an_ordinary_message_has_none_of_the_new_fields_in_its_json() {
    let b = broker(Binding::Enforce).await;
    one_sent(&b, "fyi", false).await;
    let m = &unread(&b, "machine-a/r").await[0];
    let keys: Vec<&str> = m.as_object().unwrap().keys().map(|k| k.as_str()).collect();
    for k in ["withdrawn_at", "replaces", "receipt", "receipted_at"] {
        assert!(!keys.contains(&k), "{k} appears on an ordinary message: {m}");
    }
}
