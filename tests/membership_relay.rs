//! Membership through the relay and `watch` (docs/session-mailboxes.md, increment 1): the relay
//! passes `member_of` upstream, and `watch --member-of` is how a session drives it.

mod common;

use agent_msg_bus::client::Client;
use agent_msg_bus::hub::{Auth, Hub};
use agent_msg_bus::relay::RelayState;
use agent_msg_bus::server::AppState;
use agent_msg_bus::store::Store;
use futures_util::StreamExt;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_tungstenite::tungstenite;

const TOKEN: &str = "member-relay-test-token"; // secret-gate: allow
const REPO: &str = "machine-a/repo";
const SESSION: &str = "machine-a/repo.aaaaaaaa";
const SENDER: &str = "machine-a/sender";
static N: AtomicU32 = AtomicU32::new(0);

struct Rig {
    broker: String,
    relay: String,
}

async fn start() -> Rig {
    let n = N.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("amb-member-relay-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir); // never inherit an earlier run's files
    std::fs::create_dir_all(&dir).unwrap();
    let tokens = dir.join("tokens.json");
    std::fs::write(&tokens, format!(r#"{{"machine-a":"{TOKEN}"}}"#)).unwrap();
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(Auth::from_file(tokens.to_str().unwrap()).unwrap()),
    };
    let bl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bport = bl.local_addr().unwrap().port();
    // The relay checks its broker serves session addresses (docs/session-mailboxes.md, increment 3).
    // This broker is the real one, behind a `/health` that reports the build that does.
    tokio::spawn(async move { axum::serve(bl, common::app_reporting(state, "0.5.0")).await.unwrap() });
    let rstate = RelayState {
        broker: Arc::new(format!("http://127.0.0.1:{bport}")),
        token: Arc::new(TOKEN.to_string()),
        busy: Arc::new(Mutex::new(HashSet::new())),
        tls: agent_msg_bus::tls::client_config(None).unwrap(),
    };
    let rl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rport = rl.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(rl, agent_msg_bus::relay::app(rstate)).await.unwrap() });
    let rig = Rig { broker: format!("http://127.0.0.1:{bport}"), relay: format!("127.0.0.1:{rport}") };
    let c = Client::new(&rig.broker, TOKEN);
    tokio::task::spawn_blocking(move || {
        for (i, a) in [REPO, SESSION, SENDER].iter().enumerate() {
            c.register(a, &format!("s{i}"), "machine-a", "repo", "/x", i as i64).unwrap();
        }
    })
    .await
    .unwrap();
    rig
}

async fn send_to_repo(rig: &Rig, subject: &'static str) {
    let c = Client::new(&rig.broker, TOKEN);
    tokio::task::spawn_blocking(move || c.send(SENDER, REPO, "fyi", subject, "b", "").unwrap())
        .await
        .unwrap();
}

async fn next_message<S>(sock: &mut S, within: Duration) -> Option<serde_json::Value>
where
    S: futures_util::Stream<Item = Result<tungstenite::Message, tungstenite::Error>> + Unpin,
{
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(left, sock.next()).await {
            Ok(Some(Ok(tungstenite::Message::Text(t)))) => {
                let v: serde_json::Value = serde_json::from_str(&t).unwrap();
                // The relay's own status frames are not mail.
                if v.get("_relay").is_none() {
                    return Some(v);
                }
            }
            Ok(Some(Ok(_))) => continue,
            _ => return None,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_relay_passes_member_of_upstream() {
    let rig = start().await;
    send_to_repo(&rig, "waiting").await;
    let url = format!(
        "ws://{}/sub?addr={}&member_of={}",
        rig.relay,
        agent_msg_bus::client::urlencode(SESSION),
        agent_msg_bus::client::urlencode(REPO)
    );
    let (mut sock, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let got = next_message(&mut sock, Duration::from_secs(5)).await.expect("no repo mail through the relay");
    assert_eq!(got["subject"], "waiting");
    assert_eq!(got["mailbox"], REPO);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_with_a_member_of_reads_the_repo_mailbox_over_its_one_socket() {
    let rig = start().await;
    send_to_repo(&rig, "queued").await;
    let (mut sock, bound) =
        agent_msg_bus::watch::bind_member(&rig.relay, SESSION, None, Some(REPO)).await.expect("no socket");
    assert_eq!(bound, SESSION);
    let got = next_message(&mut sock, Duration::from_secs(5)).await.expect("no repo mail");
    assert_eq!((got["subject"].as_str(), got["mailbox"].as_str()), (Some("queued"), Some(REPO)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_watch_command_offers_member_of() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_agent-msg-bus"))
        .args(["watch", "--help"])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("--member-of"), "{text}");
}

#[test]
fn the_upstream_url_carries_member_of_only_when_given() {
    use agent_msg_bus::relay::upstream_url_member;
    let with = upstream_url_member("http://192.0.2.10:9450", "m/repo.aaaaaaaa", "s3cret", Some("m/repo")); // secret-gate: allow
    assert!(with.ends_with("&member_of=m%2Frepo"), "{with}");
    let without = upstream_url_member("https://bus.example:9450", "m/repo", "s3cret", None); // secret-gate: allow
    assert_eq!(without, "wss://bus.example:9450/sub?addr=m%2Frepo");
}
