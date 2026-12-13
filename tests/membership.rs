//! Repo-mailbox membership (docs/session-mailboxes.md, increment 1), through a real broker over a
//! real socket.
//!
//! A session subscribes to its own address with `member_of=<repo address>` and is then pushed the
//! repo mailbox's mail as well, over the one connection. These pin what only the wire shows: who is
//! pushed what, which mailbox each frame names, what replay carries, and the cursor frame.

mod common;

use agent_msg_bus::client::{urlencode, Client};
use agent_msg_bus::hub::{Auth, Hub};
use agent_msg_bus::server::{app, AppState};
use agent_msg_bus::store::Store;
use futures_util::StreamExt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_tungstenite::tungstenite;

const TOKEN: &str = "membership-test-token"; // secret-gate: allow
const REPO: &str = "machine-a/repo";
const S1: &str = "machine-a/repo.aaaaaaaa";
const S2: &str = "machine-a/repo.bbbbbbbb";
const SENDER: &str = "machine-a/sender";
static N: AtomicU32 = AtomicU32::new(0);

struct Harness {
    base: String,
}

impl Harness {
    fn client(&self) -> Client {
        Client::new(&self.base, TOKEN)
    }
    fn url(&self, addr: &str, member_of: Option<&str>) -> String {
        let host = self.base.strip_prefix("http://").unwrap();
        let mut u = format!("ws://{host}/sub?addr={}&token={TOKEN}", urlencode(addr));
        if let Some(m) = member_of {
            u.push_str(&format!("&member_of={}", urlencode(m)));
        }
        u
    }
}

async fn start() -> Harness {
    let n = N.fetch_add(1, Ordering::SeqCst);
    let dir = common::scratch(&format!("amb-member-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&dir); // never inherit an earlier run's files
    std::fs::create_dir_all(&dir).unwrap();
    let tokens = dir.join("tokens.json");
    std::fs::write(&tokens, format!(r#"{{"machine-a":"{TOKEN}"}}"#)).unwrap();
    let state = AppState {
        store: Arc::new(Mutex::new(Store::open(dir.join("bus.db").to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(Auth::from_file(tokens.to_str().unwrap()).unwrap()),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app(state)).await.unwrap();
    });
    let h = Harness { base: format!("http://127.0.0.1:{port}") };
    // The mailboxes exist, so an ack on them is accepted.
    let c = h.client();
    blocking(move || {
        for (i, a) in [REPO, S1, S2, SENDER].iter().enumerate() {
            c.register(a, &format!("s{i}"), "machine-a", "repo", "/x", i as i64).unwrap();
        }
    })
    .await;
    h
}

async fn blocking<F, R>(f: F) -> R
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    tokio::task::spawn_blocking(f).await.unwrap()
}

type Sock = tokio_tungstenite::WebSocketStream<
    tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
>;

async fn connect(h: &Harness, addr: &str, member_of: Option<&str>) -> Sock {
    let (s, _) = tokio_tungstenite::connect_async(h.url(addr, member_of)).await.unwrap();
    s
}

async fn next_text(sock: &mut Sock, within: Duration) -> Option<serde_json::Value> {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero() {
            return None;
        }
        match tokio::time::timeout(left, sock.next()).await {
            Ok(Some(Ok(tungstenite::Message::Text(t)))) => {
                return Some(serde_json::from_str(&t).unwrap())
            }
            Ok(Some(Ok(_))) => continue,
            _ => return None,
        }
    }
}

const WAIT: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(500);

async fn send(h: &Harness, to: &'static str, subject: &'static str) -> String {
    let c = h.client();
    blocking(move || c.send(SENDER, to, "fyi", subject, "b", "").unwrap()).await
}

/// An ack, with the optional `by` the acking session names itself with.
async fn ack(h: &Harness, addr: &'static str, up_to: String, by: Option<&'static str>) {
    let (url, mut body) = (format!("{}/ack", h.base), serde_json::json!({"addr": addr, "up_to_id": up_to}));
    if let Some(b) = by {
        body["by"] = serde_json::json!(b);
    }
    blocking(move || {
        ureq::post(&url).set("Authorization", &format!("Bearer {TOKEN}")).send_json(body).unwrap();
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_message_to_the_repo_address_reaches_every_live_member() {
    let h = start().await;
    let mut s1 = connect(&h, S1, Some(REPO)).await;
    let mut s2 = connect(&h, S2, Some(REPO)).await;

    let id = send(&h, REPO, "for the repo").await;

    for sock in [&mut s1, &mut s2] {
        let got = next_text(sock, WAIT).await.expect("a member was not pushed the repo mail");
        assert_eq!(got["id"], id.as_str());
        assert_eq!(got["subject"], "for the repo");
        assert_eq!(got["mailbox"], REPO, "the frame names the mailbox it came from");
        assert!(got.get("replay").is_none(), "live mail is not marked as a replay: {got}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mail_to_a_session_address_reaches_that_session_only_and_names_its_own_mailbox() {
    let h = start().await;
    let mut s1 = connect(&h, S1, Some(REPO)).await;
    let mut s2 = connect(&h, S2, Some(REPO)).await;

    send(&h, S1, "just for one").await;

    let got = next_text(&mut s1, WAIT).await.expect("the addressee was not pushed its mail");
    assert_eq!(got["subject"], "just for one");
    assert_eq!(got["mailbox"], S1);
    assert!(next_text(&mut s2, QUIET).await.is_none(), "the other member was pushed mail not meant for it");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_is_pushed_a_message_once_even_when_two_rules_reach_it() {
    // A session that is a member of its own address matches by name and by membership.
    let h = start().await;
    let mut me = connect(&h, REPO, Some(REPO)).await;

    send(&h, REPO, "once").await;

    assert_eq!(next_text(&mut me, WAIT).await.expect("no frame")["subject"], "once");
    assert!(next_text(&mut me, QUIET).await.is_none(), "the message arrived twice");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replay_on_connect_carries_the_sessions_own_backlog_then_the_repos_each_naming_its_mailbox() {
    let h = start().await;
    send(&h, REPO, "repo backlog").await;
    send(&h, S1, "own backlog").await;

    let mut s1 = connect(&h, S1, Some(REPO)).await;

    let first = next_text(&mut s1, WAIT).await.expect("no own-backlog frame");
    let second = next_text(&mut s1, WAIT).await.expect("no repo-backlog frame");
    assert_eq!((first["subject"].as_str(), first["mailbox"].as_str()), (Some("own backlog"), Some(S1)));
    assert_eq!((second["subject"].as_str(), second["mailbox"].as_str()), (Some("repo backlog"), Some(REPO)));
    assert_eq!(first["replay"], true);
    assert_eq!(second["replay"], true);
    assert!(next_text(&mut s1, QUIET).await.is_none(), "a third backlog frame");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_session_joining_is_replayed_repo_mail_the_first_has_not_acked() {
    let h = start().await;
    send(&h, REPO, "waiting").await;
    let mut s2 = connect(&h, S2, Some(REPO)).await;
    let got = next_text(&mut s2, WAIT).await.expect("no replay");
    assert_eq!((got["subject"].as_str(), got["mailbox"].as_str()), (Some("waiting"), Some(REPO)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ack_on_the_repo_mailbox_sends_a_cursor_frame_to_every_other_live_member() {
    let h = start().await;
    let mut s1 = connect(&h, S1, Some(REPO)).await;
    let mut s2 = connect(&h, S2, Some(REPO)).await;
    let id = send(&h, REPO, "shared").await;
    next_text(&mut s1, WAIT).await.expect("s1 push");
    next_text(&mut s2, WAIT).await.expect("s2 push");

    ack(&h, REPO, id.clone(), Some(S1)).await;

    let got = next_text(&mut s2, WAIT).await.expect("the other member got no cursor frame");
    assert_eq!(got["frame"], "cursor");
    assert_eq!(got["mailbox"], REPO);
    assert_eq!(got["up_to"], id.as_str());
    assert!(next_text(&mut s1, QUIET).await.is_none(), "the acking session was told of its own ack");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ack_that_moves_nothing_sends_no_cursor_frame() {
    let h = start().await;
    let mut s2 = connect(&h, S2, Some(REPO)).await;
    let id = send(&h, REPO, "shared").await;
    next_text(&mut s2, WAIT).await.expect("push");
    ack(&h, REPO, id.clone(), Some(S1)).await;
    next_text(&mut s2, WAIT).await.expect("first cursor frame");

    ack(&h, REPO, id, Some(S1)).await; // the same cursor again

    assert!(next_text(&mut s2, QUIET).await.is_none(), "a repeated ack was announced as a move");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscriber_that_sends_no_member_of_sees_the_wire_it_always_did() {
    let h = start().await;
    send(&h, REPO, "old way").await;
    let mut old = connect(&h, REPO, None).await;
    let got = next_text(&mut old, WAIT).await.expect("no replay");
    assert_eq!(got["subject"], "old way");
    assert!(got.get("mailbox").is_none(), "an old client was handed a new field: {got}");

    send(&h, REPO, "live").await;
    let live = next_text(&mut old, WAIT).await.expect("no live frame");
    assert!(live.get("mailbox").is_none(), "{live}");

    // Another session's ack moves no cursor frame to a non-member.
    let id = send(&h, REPO, "acked").await;
    next_text(&mut old, WAIT).await.expect("push");
    ack(&h, REPO, id, Some(S1)).await;
    assert!(next_text(&mut old, QUIET).await.is_none(), "a non-member was sent a cursor frame");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_of_a_pattern_is_refused() {
    let h = start().await;
    let r = tokio_tungstenite::connect_async(h.url(S1, Some("machine-a/*"))).await;
    assert!(r.is_err(), "a wildcard is not a mailbox");
}

// ---- who is woken for repo mail (D69 (c)) -------------------------------------------------------
//
// One message to the repo address reaches every live member, but only one of them should be woken
// for it, or every idle session in the repo starts the same piece of work. The broker marks that one
// member's frame `wake: true`; the others' frames carry no such field.

/// The members' live addresses, polled until the broker has dropped `gone` (a socket that has
/// closed is released by the broker asynchronously). Skips with a reason if it never does.
async fn wait_until_released(h: &Harness, gone: &str) -> bool {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let c = h.client();
        let live = blocking(move || c.peers(true).map(|p| p.live).unwrap_or_default()).await;
        if !live.iter().any(|a| a == gone) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repo_mail_wakes_exactly_one_member_the_one_connected_longest() {
    let h = start().await;
    // S2 connects second, so S1 is the longest-connected, whatever the order the map holds them in.
    let mut s1 = connect(&h, S1, Some(REPO)).await;
    let mut s2 = connect(&h, S2, Some(REPO)).await;
    send(&h, REPO, "for the repo").await;
    let first = next_text(&mut s1, WAIT).await.expect("S1 was not pushed the repo mail");
    let second = next_text(&mut s2, WAIT).await.expect("S2 was not pushed the repo mail");
    assert_eq!(first["wake"], true, "the longest-connected member was not marked to wake: {first}");
    assert!(second.get("wake").is_none(), "a second member was marked to wake too: {second}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_mark_passes_to_the_next_member_when_the_first_has_gone() {
    let h = start().await;
    let s1 = connect(&h, S1, Some(REPO)).await;
    let mut s2 = connect(&h, S2, Some(REPO)).await;
    drop(s1);
    assert!(wait_until_released(&h, S1).await, "SKIP-REASON: the broker did not release S1 in {WAIT:?}");
    send(&h, REPO, "after S1 left").await;
    let got = next_text(&mut s2, WAIT).await.expect("S2 was not pushed the repo mail");
    assert_eq!(got["wake"], true, "the remaining member was not the one to wake: {got}");
}

/// A session's own mail wakes as it always has (by kind, in the mod): the broker adds nothing to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_members_own_mail_is_never_marked_to_wake() {
    let h = start().await;
    let mut s1 = connect(&h, S1, Some(REPO)).await;
    send(&h, S1, "for one session").await;
    let got = next_text(&mut s1, WAIT).await.expect("not pushed its own mail");
    assert_eq!(got["mailbox"], S1);
    assert!(got.get("wake").is_none(), "own mail carries a wake mark: {got}");
}

/// A socket that holds the repo address itself (an older client) is not a member. It sees the wire
/// it always did, and the mark goes to a member, never to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_socket_that_is_not_a_member_never_carries_the_mark() {
    let h = start().await;
    let mut direct = connect(&h, REPO, None).await;
    let mut member = connect(&h, S1, Some(REPO)).await;
    send(&h, REPO, "for the repo").await;
    let d = next_text(&mut direct, WAIT).await.expect("the direct holder was not pushed it");
    let m = next_text(&mut member, WAIT).await.expect("the member was not pushed it");
    assert!(d.get("wake").is_none() && d.get("mailbox").is_none(), "the old wire changed: {d}");
    assert_eq!(m["wake"], true, "{m}");
}

/// A reconnect's replay is not news: the session is starting and reads its backlog, so nothing in it
/// asks for a wake.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replayed_frame_is_never_marked_to_wake() {
    let h = start().await;
    send(&h, REPO, "queued before anyone joined").await;
    let mut s1 = connect(&h, S1, Some(REPO)).await;
    let got = next_text(&mut s1, WAIT).await.expect("no replay");
    assert_eq!(got["replay"], true);
    assert!(got.get("wake").is_none(), "a replay carries a wake mark: {got}");
}
