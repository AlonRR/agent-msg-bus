//! The relay checks its upstream before it asks it for a repo mailbox (docs/session-mailboxes.md,
//! increment 3, "Compatibility and rollout").
//!
//! A broker that predates session addresses ignores `member_of` and would deliver the session's own
//! mailbox only, so repo mail would be lost without a word. The relay asks the broker's `/health`
//! first and, below the gate, does not connect: it tells the session why, on its stream, and keeps
//! trying until the broker is new enough. The brokers here are stubs that report a chosen version
//! and count the subscriptions they receive, so the test says nothing about the real build.

use agent_msg_bus::relay::RelayState;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use futures_util::StreamExt;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_tungstenite::tungstenite;

const TOKEN: &str = "relay-gate-test-token"; // secret-gate: allow
const SESSION: &str = "machine-a/repo.aaaaaaaa";
const REPO: &str = "machine-a/repo";
const WAIT: Duration = Duration::from_secs(8);

type Hits = Arc<Mutex<Vec<HashMap<String, String>>>>;

/// A stub broker: `/health` reports `version` (or no version at all for `None`), `/sub` accepts the
/// socket and records its query.
async fn stub_broker(version: Option<&'static str>) -> (String, Hits) {
    let hits: Hits = Arc::new(Mutex::new(Vec::new()));
    let health = move || async move {
        match version {
            Some(v) => Json(serde_json::json!({"ok": true, "role": "broker", "version": v})),
            None => Json(serde_json::json!({"ok": true, "role": "broker"})),
        }
    };
    async fn sub(
        State(hits): State<Hits>,
        Query(q): Query<HashMap<String, String>>,
        ws: WebSocketUpgrade,
    ) -> impl IntoResponse {
        hits.lock().unwrap().push(q);
        ws.on_upgrade(|mut socket| async move {
            while socket.recv().await.is_some() {}
        })
    }
    let router = Router::new().route("/health", get(health)).route("/sub", get(sub)).with_state(hits.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    (format!("http://127.0.0.1:{port}"), hits)
}

async fn relay_to(broker: &str) -> String {
    let st = RelayState {
        broker: Arc::new(broker.to_string()),
        token: Arc::new(TOKEN.to_string()),
        busy: Arc::new(Mutex::new(HashSet::new())),
        tls: agent_msg_bus::tls::client_config(None).unwrap(),
    };
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(l, agent_msg_bus::relay::app(st)).await.unwrap() });
    format!("127.0.0.1:{port}")
}

async fn subscribe(relay: &str, member_of: Option<&str>) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let mut url = format!("ws://{relay}/sub?addr={}", agent_msg_bus::client::urlencode(SESSION));
    if let Some(m) = member_of {
        url.push_str(&format!("&member_of={}", agent_msg_bus::client::urlencode(m)));
    }
    tokio_tungstenite::connect_async(url).await.unwrap().0
}

/// The first status frame the relay sends, within `WAIT`.
async fn first_frame(sock: &mut (impl StreamExt<Item = Result<tungstenite::Message, tungstenite::Error>> + Unpin)) -> Option<serde_json::Value> {
    tokio::time::timeout(WAIT, async {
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

/// Polls until the stub has seen `n` subscriptions (or `WAIT` passes) and returns them.
async fn hits_after(hits: &Hits, n: usize) -> Vec<HashMap<String, String>> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let seen = hits.lock().unwrap().clone();
        if seen.len() >= n || tokio::time::Instant::now() >= deadline {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_subscription_is_refused_loudly_below_the_gate_and_never_reaches_the_broker() {
    let (broker, hits) = stub_broker(Some("0.4.9")).await;
    let relay = relay_to(&broker).await;
    let mut sock = subscribe(&relay, Some(REPO)).await;
    let frame = first_frame(&mut sock).await.expect("the relay said nothing to a session it will not serve");
    assert_eq!(frame["_relay"], "upstream_too_old", "{frame}");
    let detail = frame["detail"].as_str().unwrap();
    assert!(detail.contains("0.4.9") && detail.contains("0.5.0"), "does not say which versions: {detail}");
    assert!(hits.lock().unwrap().is_empty(), "the relay subscribed upstream anyway");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broker_that_reports_no_version_is_below_the_gate() {
    let (broker, hits) = stub_broker(None).await;
    let relay = relay_to(&broker).await;
    let mut sock = subscribe(&relay, Some(REPO)).await;
    let frame = first_frame(&mut sock).await.expect("silence");
    assert_eq!(frame["_relay"], "upstream_too_old", "{frame}");
    assert!(hits.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn at_the_gate_the_relay_passes_member_of_upstream() {
    let (broker, hits) = stub_broker(Some("0.5.0")).await;
    let relay = relay_to(&broker).await;
    let _sock = subscribe(&relay, Some(REPO)).await;
    let seen = hits_after(&hits, 1).await;
    assert_eq!(seen.len(), 1, "no upstream subscription");
    assert_eq!(seen[0].get("member_of").map(String::as_str), Some(REPO));
    assert_eq!(seen[0].get("addr").map(String::as_str), Some(SESSION));
}

/// Only a membership needs the question: a plain subscription behaves as it always did, whatever the
/// broker reports, and costs no extra request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscription_with_no_member_of_is_not_gated() {
    let (broker, hits) = stub_broker(Some("0.4.9")).await;
    let relay = relay_to(&broker).await;
    let _sock = subscribe(&relay, None).await;
    let seen = hits_after(&hits, 1).await;
    assert_eq!(seen.len(), 1, "a plain subscription was held back");
    assert!(!seen[0].contains_key("member_of"));
}

/// The refusal is not final: a relay that outlives a broker upgrade connects without a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_relay_connects_once_the_broker_is_upgraded() {
    let version = Arc::new(Mutex::new("0.4.9"));
    let hits: Hits = Arc::new(Mutex::new(Vec::new()));
    #[derive(Clone)]
    struct S {
        v: Arc<Mutex<&'static str>>,
        hits: Hits,
    }
    async fn health(State(s): State<S>) -> Json<serde_json::Value> {
        Json(serde_json::json!({"ok": true, "version": *s.v.lock().unwrap()}))
    }
    async fn sub(State(s): State<S>, Query(q): Query<HashMap<String, String>>, ws: WebSocketUpgrade) -> impl IntoResponse {
        s.hits.lock().unwrap().push(q);
        ws.on_upgrade(|mut socket| async move { while socket.recv().await.is_some() {} })
    }
    let router = Router::new()
        .route("/health", get(health))
        .route("/sub", get(sub))
        .with_state(S { v: version.clone(), hits: hits.clone() });
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    let relay = relay_to(&format!("http://127.0.0.1:{port}")).await;
    let mut sock = subscribe(&relay, Some(REPO)).await;
    let frame = first_frame(&mut sock).await.expect("silence");
    assert_eq!(frame["_relay"], "upstream_too_old");
    *version.lock().unwrap() = "0.5.0";
    assert_eq!(hits_after(&hits, 1).await.len(), 1, "the relay never connected after the upgrade");
}
