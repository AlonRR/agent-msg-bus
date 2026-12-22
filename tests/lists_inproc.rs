//! The parts of groups, send lists and approvals that need the clock or a socket: held timers
//! (driven with an explicit `now`, never a sleep), the answer the broker sends to a decided request,
//! live push, `/sub` under `group/`, the client's check for `"group": true`, and the notice's command.

mod common;

use agent_msg_bus::hub::{Auth, Binding, Hub};
use agent_msg_bus::server::{app, fire_timers, send_answers, AppState};
use agent_msg_bus::store::Store;
use common::broker::{answer, host_in, TOKEN_A, TOKEN_B, TOKEN_C};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

static N: AtomicU32 = AtomicU32::new(0);
const ENV: &str = "machine-c/env-1";

struct Rig {
    base: String,
    db: PathBuf,
    state: AppState,
}

async fn rig(requests_to: Option<&str>) -> Rig {
    let dir = common::scratch(&format!("amb-listsin-{}-{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst)));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let tokens = dir.join("tokens.json");
    std::fs::write(&tokens, format!(r#"{{"machine-a":"{TOKEN_A}","machine-b":"{TOKEN_B}","machine-c":"{TOKEN_C}"}}"#)).unwrap();
    let mut auth = Auth::from_file(tokens.to_str().unwrap())
        .unwrap()
        .with_binding(Binding::Warn)
        .with_send_limits(&["machine-c".to_string()])
        .unwrap();
    if let Some(to) = requests_to {
        auth = auth.with_requests_to(to).unwrap();
    }
    let db = dir.join("bus.db");
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(db.to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(auth),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let routes = app(state.clone());
    tokio::spawn(async move {
        axum::serve(listener, routes).await.unwrap();
    });
    Rig { base: format!("http://127.0.0.1:{port}"), db, state }
}

async fn blocking<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    tokio::task::spawn_blocking(f).await.unwrap()
}

async fn post(r: &Rig, token: &'static str, path: &str, body: Value) -> (u16, Value) {
    let (url, auth) = (format!("{}{path}", r.base), format!("Bearer {token}"));
    blocking(move || answer(ureq::post(&url).set("Authorization", &auth).send_json(body))).await
}

async fn unread(r: &Rig, token: &'static str, addr: &str) -> Vec<String> {
    let (url, auth) = (format!("{}/messages?addr={addr}&unread=1&limit=50", r.base), format!("Bearer {token}"));
    let (c, v) = blocking(move || answer(ureq::get(&url).set("Authorization", &auth).call())).await;
    assert_eq!(c, 200, "{v}");
    v["messages"].as_array().unwrap().iter().map(|m| m["subject"].as_str().unwrap().to_string()).collect()
}

async fn host(r: &Rig, args: &'static [&'static str]) -> (bool, String, String) {
    let db = r.db.clone();
    blocking(move || host_in(&db, args)).await
}

fn later() -> time::OffsetDateTime {
    time::OffsetDateTime::now_utc() + time::Duration::hours(2)
}

// ---- timers -------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_timer_set_before_an_entry_was_removed_is_not_delivered_when_it_comes_due() {
    let r = rig(None).await;
    for a in ["machine-b/inbox", ENV] {
        let t = if a.starts_with("machine-b") { TOKEN_B } else { TOKEN_C };
        post(&r, t, "/register", json!({"addr": a})).await;
    }
    assert!(host(&r, &["add", "send/machine-c/env-1", "machine-b/inbox"]).await.0);
    let (c, v) = post(&r, TOKEN_C, "/timer", json!({"from": ENV, "to": "machine-b/inbox", "kind": "fyi", "subject": "late", "in_secs": 3600})).await;
    assert_eq!(c, 200, "{v}");
    assert!(host(&r, &["remove", "send/machine-c/env-1", "machine-b/inbox"]).await.0);
    assert_eq!(fire_timers(&r.state, later()), 0, "a timer came due after its entry was removed and was delivered");
    assert!(unread(&r, TOKEN_B, "machine-b/inbox").await.is_empty());
    // It was dropped, not held for another try.
    let held = r.state.store.lock().unwrap().timers_for(ENV).unwrap();
    assert!(held.is_empty(), "{held:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timer_to_a_group_takes_the_members_when_it_comes_due_and_is_dropped_if_none_are_left() {
    let r = rig(None).await;
    for (t, a) in [(TOKEN_A, "machine-a/sender"), (TOKEN_B, "machine-b/inbox"), (TOKEN_C, "machine-c/inbox")] {
        post(&r, t, "/register", json!({"addr": a})).await;
    }
    assert!(host(&r, &["add", "group/home", "machine-b/inbox"]).await.0);
    let set = |subject: &'static str| json!({"from": "machine-a/sender", "to": "group/home", "kind": "fyi", "subject": subject, "in_secs": 3600});
    let (c, v) = post(&r, TOKEN_A, "/timer", set("held")).await;
    assert_eq!((c, &v["group"]), (200, &json!(true)), "{v}");
    assert!(host(&r, &["add", "group/home", "machine-c/inbox"]).await.0, "joined while the timer was held");
    assert_eq!(fire_timers(&r.state, later()), 1);
    assert_eq!(unread(&r, TOKEN_B, "machine-b/inbox").await, ["held"]);
    assert_eq!(unread(&r, TOKEN_C, "machine-c/inbox").await, ["held"], "members are those when it came due");
    // An empty group when it comes due: dropped, nothing stored.
    let (c, _) = post(&r, TOKEN_A, "/timer", set("gone")).await;
    assert_eq!(c, 200);
    assert!(host(&r, &["remove", "group/home", "machine-b/inbox"]).await.0 && host(&r, &["remove", "group/home", "machine-c/inbox"]).await.0);
    assert_eq!(fire_timers(&r.state, later()), 0);
    // And a timer to an empty group is refused at once.
    let (c, _) = post(&r, TOKEN_A, "/timer", set("never")).await;
    assert_eq!(c, 400);
}

// ---- sockets ------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_live_member_is_pushed_a_group_message_and_nothing_can_subscribe_under_group() {
    let r = rig(None).await;
    post(&r, TOKEN_A, "/register", json!({"addr": "machine-a/sender"})).await;
    assert!(host(&r, &["add", "group/home", "machine-b/*"]).await.0);
    let ws_base = r.base.replace("http://", "ws://");
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{ws_base}/sub?addr=machine-b/inbox&token={TOKEN_B}")).await.unwrap(); // secret-gate: allow
    let (c, v) = post(&r, TOKEN_A, "/send", json!({"from": "machine-a/sender", "to": "group/home", "kind": "fyi", "subject": "push"})).await;
    assert_eq!((c, &v["pushed_to"]), (200, &json!(1)), "{v}");
    let frame = tokio::time::timeout(std::time::Duration::from_secs(20), ws.next()).await.expect("a frame").unwrap().unwrap();
    let m: Value = serde_json::from_str(&frame.into_text().unwrap()).unwrap();
    assert_eq!((m["subject"].as_str(), m["to"].as_str()), (Some("push"), Some("group/home")), "{m}");
    // `/sub` as `group/home`, or as a member of it, is refused before anything is claimed.
    for q in [format!("addr=group/home&token={TOKEN_A}"), format!("addr=machine-a/x&member_of=group/home&token={TOKEN_A}")] { // secret-gate: allow
        let refused = tokio_tungstenite::connect_async(format!("{ws_base}/sub?{q}")).await;
        assert!(refused.is_err(), "a subscription under group/ was accepted");
    }
}

// ---- the client ---------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn the_client_fails_when_the_broker_does_not_say_group() {
    // A broker that predates groups stores the message for nobody and answers as for any send.
    let old = axum::Router::new().route(
        "/send",
        // The body is read before the answer, or closing on it can abort the client's connection.
        axum::routing::post(|_: axum::body::Bytes| async { axum::Json(json!({"id": "20260101T000000000-000000001", "pushed_to": 0})) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, old).await.unwrap();
    });
    let outcome = blocking(move || {
        let c = agent_msg_bus::client::Client::new(&url, "t");
        (c.send("machine-a/s", "group/home", "fyi", "s", "b", ""), c.send("machine-a/s", "machine-b/x", "fyi", "s", "b", ""))
    })
    .await;
    let why = outcome.0.expect_err("a send to a group was reported as sent by a broker that does not know groups").to_string();
    assert!(why.contains("does not support groups"), "{why}");
    assert!(outcome.1.is_ok(), "a plain send must not need the field");
}

// ---- requests, notices and answers ----------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn the_notice_command_is_made_of_checked_parts_and_never_the_reason() {
    let r = rig(Some("machine-a/owner")).await;
    post(&r, TOKEN_A, "/register", json!({"addr": "machine-a/owner"})).await;
    let evil = "\"; rm -rf / #$(whoami) `id` \n--expect x";
    let (c, v) = post(&r, TOKEN_C, "/list/request", json!({"addr": "machine-c/inbox", "list": "group/home", "action": "add", "entry": "machine-c/inbox", "reason": evil})).await;
    assert_eq!(c, 200, "{v}");
    // A list, entry or asker with a quote or a shell character is refused, not stored.
    for bad in ["machine-c/in\"box", "machine-c/in;box", "machine-c/in$box", "machine-c/in`box", "machine-c/in'box", "machine-c/in\nbox"] {
        let (c, _) = post(&r, TOKEN_C, "/list/request", json!({"addr": bad, "list": "group/home", "action": "add", "entry": bad})).await;
        assert!(c == 400 || c == 403, "{bad:?} was accepted: {c}");
    }
    let notes = r.state.store.lock().unwrap().pending_for("machine-a/owner").unwrap();
    assert_eq!(notes.len(), 1);
    let cmd = notes[0].body.lines().find(|l| l.starts_with("agent-msg-bus group approve")).expect("an approve line");
    assert_eq!(cmd, format!("agent-msg-bus group approve {} --expect \"group/home add machine-c/inbox\"", v["request"]));
    assert!(!cmd.contains("rm") && !cmd.contains('$') && !cmd.contains('`'), "{cmd}");
    let quoted: Vec<&str> = notes[0].body.lines().filter(|l| l.starts_with("> ")).collect();
    assert_eq!(quoted.len(), 1, "the reason is one quoted line: {}", notes[0].body);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_broker_sends_the_asker_the_answer_once_in_both_cases_even_to_a_limited_sender() {
    let r = rig(None).await;
    // The asker is a limited sender that never registered a mailbox: the answer must still reach it.
    let ask = |entry: &'static str| json!({"addr": ENV, "list": "send/machine-c/env-1", "action": "add", "entry": entry, "reason": "r"});
    let (_, one) = post(&r, TOKEN_C, "/list/request", ask("machine-b/one")).await;
    let (_, two) = post(&r, TOKEN_C, "/list/request", ask("machine-b/two")).await;
    assert_eq!(send_answers(&r.state), 0, "an undecided request was answered");
    let id1 = one["request"].as_i64().unwrap().to_string();
    let id2 = two["request"].as_i64().unwrap().to_string();
    let db = r.db.clone();
    let (a, b) = blocking(move || {
        (
            host_in(&db, &["approve", &id1, "--expect", "send/machine-c/env-1 add machine-b/one"]),
            host_in(&db, &["refuse", &id2]),
        )
    })
    .await;
    assert!(a.0 && b.0, "{a:?} {b:?}");
    assert_eq!(send_answers(&r.state), 2);
    assert_eq!(send_answers(&r.state), 0, "an answer was sent twice");
    let got = unread(&r, TOKEN_C, ENV).await;
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(got.iter().any(|s| s.contains("approved") && s.contains("machine-b/one")), "{got:?}");
    assert!(got.iter().any(|s| s.contains("refused") && s.contains("machine-b/two")), "{got:?}");
    // The one the owner approved is now allowed; the refused one is not.
    let send = |to: &'static str| json!({"from": ENV, "to": to, "kind": "fyi", "subject": "s"});
    assert_eq!(post(&r, TOKEN_C, "/send", send("machine-b/one")).await.0, 200);
    assert_eq!(post(&r, TOKEN_C, "/send", send("machine-b/two")).await.0, 403);
}
