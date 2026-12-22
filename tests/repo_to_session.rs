//! A send from a repo address to a session address that also reads that repo mailbox. The two
//! addresses differ, so the session is the recipient like any other, also once the repo address has
//! been migrated into its mailbox.

mod common;

use agent_msg_bus::client::Client;
use agent_msg_bus::hub::{Auth, Hub};
use agent_msg_bus::server::{app, AppState};
use agent_msg_bus::store::Store;
use futures_util::StreamExt;
use serde_json::Value;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_tungstenite::tungstenite;

const TOKEN: &str = "repo-to-session-test-token"; // secret-gate: allow (a test fixture)
const REPO: &str = "machine-a/thing";
const SESSION: &str = "machine-a/thing.0123abcd";
const SOON: Duration = Duration::from_secs(8);
const QUIET: Duration = Duration::from_millis(700);
static N: AtomicU32 = AtomicU32::new(0);

async fn blocking<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    tokio::task::spawn_blocking(f).await.unwrap()
}

async fn with<R: Send + 'static>(base: &str, f: impl FnOnce(Client) -> R + Send + 'static) -> R {
    let base = base.to_string();
    blocking(move || f(Client::new(&base, TOKEN))).await
}

/// A broker with both addresses registered.
async fn rig() -> String {
    let n = N.fetch_add(1, Ordering::SeqCst);
    let dir = common::scratch(&format!("amb-reposess-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("tokens.json"), format!(r#"{{"machine-a":"{TOKEN}"}}"#)).unwrap();
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(Auth::from_file(dir.join("tokens.json").to_str().unwrap()).unwrap()),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move { axum::serve(listener, app(state)).await.unwrap() });
    for a in [REPO, SESSION] {
        with(&base, move |c| c.register(a, "s", "machine-a", "thing", "/w", 1).unwrap()).await;
    }
    base
}

async fn send(base: &str) -> String {
    with(base, |c| c.send(REPO, SESSION, "request", "s", "b", "").unwrap()).await
}

/// What `read --unread` of the session lists, alone and covering the repo mailbox: the same ids.
async fn unread(base: &str) -> Vec<String> {
    let (own, total) = with(base, |c| c.read_unread(SESSION, 100).unwrap()).await;
    assert_eq!(own.len(), total);
    let own: Vec<String> = own.into_iter().map(|m| m.id).collect();
    let (covering, total) = with(base, |c| c.read_unread_covering(SESSION, REPO, 100).unwrap()).await;
    assert_eq!(total, own.len(), "a message counted twice, or missed: {covering:?}");
    assert_eq!(covering.into_iter().map(|(m, _)| m.id).collect::<Vec<_>>(), own);
    own
}

type Sock = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// The session's socket, as a member of the repo mailbox.
async fn connect(base: &str) -> Sock {
    let host = base.strip_prefix("http://").unwrap();
    let url = format!("ws://{host}/sub?addr={SESSION}&member_of={REPO}&token={TOKEN}"); // secret-gate: allow (the test fixture)
    tokio_tungstenite::connect_async(url).await.unwrap().0
}

/// The ids pushed or replayed until the socket goes quiet, having waited `SOON` for the first.
async fn frames(sock: &mut Sock) -> Vec<String> {
    let mut got = Vec::new();
    let mut within = SOON;
    while let Ok(Some(Ok(frame))) = tokio::time::timeout(within, sock.next()).await {
        let tungstenite::Message::Text(t) = frame else { continue };
        let v: Value = serde_json::from_str(&t).unwrap();
        if let Some(id) = v.get("id").and_then(|i| i.as_str()) {
            got.push(id.to_string());
            within = QUIET;
        }
    }
    got
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_from_the_repo_address_reaches_the_session_live_and_unread() {
    let base = rig().await;
    let queued = send(&base).await;
    let mut sock = connect(&base).await;
    assert_eq!(frames(&mut sock).await, std::slice::from_ref(&queued), "replayed once");
    let live = send(&base).await;
    assert_eq!(frames(&mut sock).await, std::slice::from_ref(&live), "pushed once");
    assert_eq!(unread(&base).await, [queued, live]);
}

#[tokio::test(flavor = "multi_thread")]
async fn it_still_does_once_the_repo_address_is_migrated_into_the_session_mailbox() {
    let base = rig().await;
    let before = send(&base).await;
    with(&base, |c| c.migrate(REPO, SESSION).unwrap()).await;
    let after = send(&base).await;
    assert_eq!(unread(&base).await, [before.clone(), after.clone()], "offline");

    let mut sock = connect(&base).await;
    assert_eq!(frames(&mut sock).await, [before.clone(), after.clone()], "each replayed once");
    let live = send(&base).await;
    assert_eq!(frames(&mut sock).await, std::slice::from_ref(&live), "pushed once");
    assert_eq!(unread(&base).await, [before, after, live]);
}
