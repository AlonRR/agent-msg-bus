//! HTTP + WebSocket surface. This is the frozen wire contract from `docs/plan.md`.
//!
//! Clients bind to `/register`, `/send`, `/ack`, `/peers`, `/sub` — never to the storage behind
//! them. That is what makes the core swappable: if hand-rolled durability disappoints, this surface
//! can sit in front of NATS instead and no client changes.

use crate::hub::{Auth, Binding, Hub, Push};
use crate::store::{KeyedSend, Message, NewMessage, Refusal, Registration, Store};
use axum::extract::ws::{CloseCode, CloseFrame, Message as Ws, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// WebSocket close code 1001: the endpoint is going away.
///
/// The Phase 0 probe simply exited, which the client saw as 1006 (abnormal, no close handshake).
/// A client cannot tell that apart from a network fault, so an orderly shutdown must say so.
const CLOSE_GOING_AWAY: CloseCode = 1001;

/// Idle sockets survived 60 minutes of total silence on loopback during Phase 0, so this is a
/// precaution against the *untested* LAN path through the lab's firewall — not a fix for an observed
/// failure. Do not let this comment drift into claiming otherwise.
const PING_INTERVAL: Duration = Duration::from_secs(30);

/// How long a subscriber may send nothing at all — not even a pong — before its socket is presumed
/// dead and its address released.
///
/// **Deliberately more generous than the relay's 90s equivalent**, and the asymmetry is the point.
/// The relay counts frames the broker is *guaranteed* to send, so three intervals is safe there.
/// Here the broker counts pongs a client is only *expected* to send: every standard WebSocket
/// client answers a ping automatically, but a client that did not would be disconnected every
/// cycle, which is a worse failure than the one being fixed. Five intervals keeps that margin while
/// still cutting the observed blind window from ~17 minutes to under three.
const CLIENT_SILENCE_LIMIT: Duration = Duration::from_secs(150);

/// Whether a subscriber that has sent nothing for this long should be treated as gone.
///
/// **A half-open socket does not close itself, and writing to one does not fail.** The bytes go
/// into the OS send buffer and sit there until TCP retransmission is exhausted — roughly 15 minutes
/// on Windows — so `tx.send()` returning an error is far too slow to be the only liveness signal.
///
/// Measured on a tunnelled laptop entering Modern Standby, from the broker's own `peers` output:
/// the address read `live` for **16m13s** after one sleep and **17m39s** after another. Worse than
/// a stale column, the phantom socket also made `/sub` answer 409 to the legitimate owner's
/// reconnect for 15m31s across 35 attempts — so failing to notice a dead client locked the address
/// against its real holder's return.
fn client_is_stale(since_last_frame: Duration) -> bool {
    since_last_frame > CLIENT_SILENCE_LIMIT
}

#[cfg(test)]
mod liveness_tests {
    use super::*;

    /// The failure this exists to prevent, measured twice: a sleeping machine reported as `live`
    /// for over a quarter of an hour, because the broker pinged, received the pong, and threw it
    /// away — leaving a write-side error as its only notion of death.
    #[test]
    fn a_subscriber_silent_past_the_ping_interval_is_presumed_gone() {
        assert!(
            client_is_stale(Duration::from_secs(16 * 60 + 13)),
            "the 16m13s blind window measured in the field was still treated as live"
        );
        assert!(client_is_stale(Duration::from_secs(200)));
    }

    /// But a client is only *expected* to pong, not guaranteed to. Disconnecting one that is merely
    /// slow would be a worse failure than the seventeen-minute window, so the margin is wide.
    #[test]
    fn a_few_missed_pongs_are_tolerated_rather_than_disconnecting_a_slow_client() {
        assert!(!client_is_stale(Duration::from_secs(35)), "dropped on one missed pong");
        assert!(!client_is_stale(Duration::from_secs(95)), "dropped on three missed pongs");
        assert!(!client_is_stale(CLIENT_SILENCE_LIMIT), "fired exactly at the limit");
    }

    /// The whole point is that this is far tighter than TCP's own timeout, which is what the broker
    /// was effectively relying on.
    #[test]
    fn the_limit_is_well_inside_the_tcp_retransmission_window_it_replaces() {
        assert!(
            CLIENT_SILENCE_LIMIT < Duration::from_secs(15 * 60),
            "no better than the ~15 minute TCP behaviour it exists to pre-empt"
        );
        assert!(
            CLIENT_SILENCE_LIMIT > PING_INTERVAL * 3,
            "tighter than the relay's margin, which risks dropping a slow-ponging client"
        );
    }
}

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<Mutex<Store>>,
    pub hub: Arc<Hub>,
    pub auth: Arc<Auth>,
}

pub fn app(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/register", post(register))
        .route("/send", post(send))
        .route("/ack", post(ack))
        .route("/withdraw", post(withdraw))
        .route("/replace", post(replace))
        .route("/status", get(status))
        .route("/peers", get(peers))
        .route("/pending", get(pending))
        .route("/pending/sub", get(pending_sub))
        .route("/forget", post(forget))
        .route("/migrate", post(migrate))
        .route("/messages", get(messages))
        .route("/orphans", get(orphans))
        .route("/orphans/delete", post(delete_orphan))
        .route("/prune", post(prune))
        .route("/sub", get(sub))
        .route("/timer", post(set_timer))
        .route("/timers", get(timers))
        .route("/timer/cancel", post(cancel_timer))
        .route("/list/request", post(list_request))
        .route("/list", get(sender_list))
        .with_state(state)
}

// ---- auth ------------------------------------------------------------------

fn token_from(headers: &HeaderMap, q: &HashMap<String, String>) -> Option<String> {
    if let Some(v) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        if let Some(rest) = v.strip_prefix("Bearer ") {
            return Some(rest.to_string());
        }
    }
    q.get("token").cloned()
}

/// A rejection is always an explicit, visible 401 with a reason. The failure mode this project
/// exists to eliminate is the silent one: the old bus's watch registration failed quietly and
/// looked exactly like an idle bus for five days.
fn unauthorized() -> Response {
    (StatusCode::UNAUTHORIZED, Json(serde_json::json!({"error": "invalid or missing token"})))
        .into_response()
}

/// Token binding for the addresses a request acts for (see `Auth::mismatch`).
///
/// `Ok(None)`: nothing to say. `Ok(Some(w))`: warn mode let a mismatch through, and `w` goes back
/// to the sender as `binding_warning`, because the sender is the one who can fix it and the broker's
/// log is read by someone else. `Err(why)`: enforce mode refuses it, before anything happened;
/// answer with `forbidden(&why)`.
fn bind(
    st: &AppState,
    bearer: Option<&str>,
    route: &str,
    addrs: &[&str],
) -> Result<Option<String>, String> {
    let why: Vec<String> = addrs.iter().filter_map(|a| st.auth.mismatch(bearer, a)).collect();
    if why.is_empty() {
        return Ok(None);
    }
    let why = why.join("; ");
    match st.auth.binding_for(bearer) {
        Binding::Warn => {
            eprintln!("agent-msg-bus: token binding, let through (warn) on /{route}: {why}");
            Ok(Some(why))
        }
        Binding::Enforce => {
            eprintln!("agent-msg-bus: token binding, refused on /{route}: {why}");
            Err(why)
        }
    }
}

/// The read limit for a request that reads `addr`'s mail (`serve --read-binding`,
/// `--read-enforce`). `Err(why)`: refuse it with `forbidden(&why)`, before anything happened. In
/// warn mode the broker's log is the only record: it is for the operator deciding whether to
/// enforce, and the reader has done nothing to fix.
fn bind_read(st: &AppState, bearer: Option<&str>, route: &str, addr: &str) -> Result<(), String> {
    let Some(why) = st.auth.mismatch(bearer, addr) else { return Ok(()) };
    match st.auth.read_binding(bearer) {
        Binding::Warn => {
            eprintln!("agent-msg-bus: read binding, let through (warn) on /{route}: {why}");
            Ok(())
        }
        Binding::Enforce => {
            eprintln!("agent-msg-bus: read binding, refused on /{route}: {why}");
            Err(why)
        }
    }
}

/// The same limit for a route that works on many addresses at once: leave out what is not the
/// token's own machine's, or in warn mode leave it in and log how much that would have been.
fn keep_own<T>(
    st: &AppState,
    bearer: Option<&str>,
    route: &str,
    items: &mut Vec<T>,
    own: impl Fn(&T) -> bool,
) {
    match st.auth.read_binding(bearer) {
        Binding::Enforce => items.retain(own),
        Binding::Warn => {
            let others = items.iter().filter(|i| !own(i)).count();
            if others > 0 {
                let mine = bearer.and_then(|t| st.auth.machine_for(t)).unwrap_or_default();
                eprintln!(
                    "agent-msg-bus: read binding, let through (warn) on /{route}: {others} of {} \
                     entries belong to machines other than '{mine}', whose token this is",
                    items.len()
                );
            }
        }
    }
}

fn forbidden(why: &str) -> Response {
    (StatusCode::FORBIDDEN, Json(serde_json::json!({"error": why}))).into_response()
}

/// A success reply, carrying `binding_warning` when warn mode let a mismatch through.
fn reply(mut v: serde_json::Value, warning: Option<String>) -> Response {
    if let (Some(w), Some(o)) = (warning, v.as_object_mut()) {
        o.insert("binding_warning".into(), w.into());
    }
    Json(v).into_response()
}

// ---- HTTP ------------------------------------------------------------------

/// Reports the broker's own build.
///
/// Nothing on the wire used to carry a version, so "is the fix deployed over there?" could only be
/// answered by hashing files on each machine. This is the one endpoint every client can already
/// reach without a token, which makes it the right place to answer it.
async fn health() -> impl IntoResponse {
    // `self_delivery`: a message to the sender's own address is delivered. Said as a capability, for
    // a client that must know before it sends (`job run`).
    Json(serde_json::json!({"ok": true, "role": "broker", "version": crate::VERSION, "self_delivery": true}))
}

#[derive(Deserialize)]
pub struct RegisterBody {
    pub addr: String,
    /// The client build registering. Sent automatically by `Client`, never by a caller, so it
    /// cannot disagree with the binary that actually made the request.
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub machine: String,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub cwd: String,
    #[serde(default)]
    pub pid: i64,
}

/// `addr` registered, read or acked: that is activity, and a session address with no socket drains
/// from its last. A live socket holds the address open, so nothing is stamped for one. Best effort:
/// a store error here must never fail the request that caused it.
fn note_activity(st: &AppState, addr: &str, repo: Option<&str>) {
    if st.hub.is_live(addr) {
        return;
    }
    if let Err(e) = st.store.lock().unwrap().note_activity(addr, repo, time::OffsetDateTime::now_utc()) {
        eprintln!("agent-msg-bus: could not note activity of {addr}: {e}");
    }
}

async fn register(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<RegisterBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    if let Some(refused) = reserved_name(&b.addr) {
        return refused;
    }
    let warning = match bind(&st, bearer.as_deref(), "register", &[&b.addr]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    let reg = Registration {
        addr: b.addr.clone(),
        version: b.version,
        session_id: b.session_id,
        machine: b.machine,
        repo: b.repo,
        cwd: b.cwd,
        pid: b.pid,
    };
    let registered = st.store.lock().unwrap().register(&reg);
    match registered {
        Ok(()) => {
            // The hook registers a session address with its repo's name. That is how the broker
            // learns it belongs to a repo, so it can drain though it never subscribes. A returning
            // session takes its name back, as a subscribing one does. A registration that does not
            // name the repo (an older client, a pin) makes nothing drainable.
            let repo = crate::hook::repo_of_session_address(&reg.addr)
                .filter(|r| r.split_once('/').is_some_and(|(_, name)| !reg.repo.is_empty() && name == reg.repo));
            if let Some(r) = &repo {
                if let Err(e) = st.store.lock().unwrap().take_back(&reg.addr, time::OffsetDateTime::now_utc()) {
                    eprintln!("agent-msg-bus: could not take {} back from a drain: {e}", reg.addr);
                }
                note_activity(&st, &reg.addr, Some(r));
            } else {
                note_activity(&st, &reg.addr, None);
            }
            reply(serde_json::json!({"addr": b.addr}), warning)
        }
        Err(e) => server_error(e),
    }
}

#[derive(Deserialize)]
pub struct SendBody {
    pub from: String,
    pub to: String,
    #[serde(default = "default_kind")]
    pub kind: String,
    pub subject: String,
    #[serde(default)]
    pub body: String,
    #[serde(default)]
    pub reply_to: String,
    /// Ask for a delivery receipt: when the recipient acks past this message, the broker sends the
    /// sender one message of kind `receipt`. A broker that predates it ignores the field.
    #[serde(default)]
    pub receipt: bool,
    /// A key the sender chose for this send, so it can repeat it after a lost answer without the
    /// message being stored twice (`Store::send_keyed`). A broker that predates it ignores the
    /// field, which a client sees by the reply's missing `key: true`.
    #[serde(default)]
    pub key: Option<String>,
    /// Signed senders: the hex Ed25519 signature over this request, and the Unix time (seconds) it
    /// was made at. Both or neither. See `crate::sign` and docs/usage.md.
    #[serde(default)]
    pub sig: Option<String>,
    #[serde(default)]
    pub signed_at: Option<i64>,
}

/// The longest repeat key, in characters.
const SEND_KEY_MAX: usize = 200;

/// Why `key` cannot be a repeat key, or `None` if it can. An empty one is refused rather than read
/// as "no key": the sender asked for a guard it would not get.
fn send_key_refusal(key: &str) -> Option<String> {
    let n = key.chars().count();
    if n == 0 || n > SEND_KEY_MAX {
        return Some(format!("`key` must be 1 to {SEND_KEY_MAX} characters; this one has {n}"));
    }
    key.chars()
        .any(char::is_control)
        .then(|| "`key` must not contain control characters, such as a line break or a tab".into())
}

fn default_kind() -> String {
    "fyi".into()
}

/// A refusal for a request that claims to be one of the broker's own addresses (`broker/receipt`,
/// `broker/drain`), or sends a kind only the broker may send (`receipt`, `drained`). Answered before
/// the token binding, so the reason named is the real one in every binding mode: warn mode lets a
/// mismatched sender through, and this must not be let through.
fn forged_receipt(from: &str, kind: &str) -> Option<Response> {
    if let Some(refused) = reserved_name(from) {
        return Some(refused);
    }
    if from == crate::store::RECEIPT_FROM || from == crate::store::DRAIN_FROM || from == crate::store::REQUEST_FROM {
        let what = match from {
            crate::store::DRAIN_FROM => "drained notices",
            crate::store::REQUEST_FROM => "list request notices and answers",
            _ => "delivery receipts",
        };
        return Some(forbidden(&format!(
            "{from} is the broker's own address: {what} come only from the broker, and \
             nothing can send as it"
        )));
    }
    if kind.eq_ignore_ascii_case(crate::store::RECEIPT_KIND) {
        return Some(bad_request(
            "kind `receipt` is reserved for the broker's delivery receipts; pick another kind",
        ));
    }
    if kind.eq_ignore_ascii_case(crate::store::DRAIN_KIND) {
        return Some(bad_request(
            "kind `drained` is reserved for the broker's notice to a session whose mail was drained; \
             pick another kind",
        ));
    }
    None
}

/// A refusal for an address on the machine `group`, which is where broadcast groups live and never a
/// mailbox: nothing registers, subscribes, migrates or sends as it. Answered before the token binding,
/// so it holds in every binding mode.
fn reserved_name(addr: &str) -> Option<Response> {
    crate::store::is_group_machine(addr).then(|| {
        forbidden(&format!(
            "`{addr}` is on the machine `group`, which is reserved for broadcast groups: it is a list \
             of members, never a mailbox, so nothing can register, subscribe or send as it"
        ))
    })
}

/// A send from `from`, to `to`, held to the list of its sender when the limit applies (`serve
/// --limit-sends`): by the token's machine or by the sender's. `Some`: refuse it with this, before
/// anything is stored. The one check every route that can carry a message makes.
///
/// `answering`: the send's reply_to and repeat key, from `/send` alone, which may also answer a mailbox
/// that wrote to it (`Store::reply_allowed`). `store` is the caller's guard, so what is counted here
/// still holds when the message is stored.
fn send_limit_refusal(
    st: &AppState,
    store: &Store,
    bearer: Option<&str>,
    route: &str,
    (from, to): (&str, &str),
    answering: Option<(&str, Option<&str>)>,
) -> Option<Response> {
    if !st.auth.send_limit_applies(bearer, from) {
        return None;
    }
    // A limited token acts only for its own machine's addresses (`bind` enforces it for such a token
    // already); this is the same rule for a sender whose machine is limited and whose token is not.
    let verdict = match (store.send_allowed(from, to), answering) {
        (Ok(Err(_)), Some((re, key))) if !re.is_empty() && !to.contains('*') => {
            store.reply_allowed(from, to, re, key, time::OffsetDateTime::now_utc())
        }
        (listed, _) => listed,
    };
    match verdict {
        Ok(Ok(())) => None,
        Ok(Err(why)) => {
            eprintln!("agent-msg-bus: send limit, refused on /{route}: {why}");
            Some(forbidden(&why))
        }
        Err(e) => Some(server_error(e)),
    }
}

// ---- signed senders ---------------------------------------------------------

/// Why a request was refused over its signature: the status, and the reason in words.
struct SigRefusal(StatusCode, String);

impl SigRefusal {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({"error": self.1}))).into_response()
    }
}

/// The address whose key verified this request, `Ok(None)` when it is not signed, or the refusal.
///
/// A request that carries a signature is always checked, whatever its address: one for an address
/// with no key is refused naming it, so a client that was told to sign never believes it did. A
/// bad signature for a keyed address is a 403 with the reason. Both `sig` and `signed_at` or
/// neither (400). Called after the token binding, before anything is stored.
fn check_signature(
    st: &AppState,
    f: &crate::sign::Fields,
    sig: Option<&str>,
    signed_at: Option<i64>,
) -> Result<Option<String>, SigRefusal> {
    let signers = st.auth.signers();
    match (sig, signed_at) {
        (Some(sig), Some(at)) => {
            let now = time::OffsetDateTime::now_utc().unix_timestamp();
            match signers.verify(f, sig, at, now) {
                Ok(()) => Ok(Some(f.from.to_string())),
                Err(why) => {
                    eprintln!("agent-msg-bus: signature refused on /{} for {}: {why}", f.route, f.from);
                    Err(SigRefusal(StatusCode::FORBIDDEN, why))
                }
            }
        }
        (Some(_), None) | (None, Some(_)) => {
            Err(SigRefusal(
                StatusCode::BAD_REQUEST,
                "a signed request carries both `sig` and `signed_at`, or neither".into(),
            ))
        }
        (None, None) if signers.is_keyed(f.from) => unsigned_for_keyed_address(f),
        (None, None) => Ok(None),
    }
}

/// D53 (a), decided 13 Dec 2026: a request that does NOT carry a signature, for an address the
/// broker holds a key for, is refused with a 403 naming the fix, and nothing is stored. Addresses
/// with no key are unaffected: unsigned is accepted and stored unmarked. This is the one place
/// that decides; it applies alike to /send, /replace, /withdraw, /timer and /timer/cancel.
fn unsigned_for_keyed_address(f: &crate::sign::Fields) -> Result<Option<String>, SigRefusal> {
    eprintln!("agent-msg-bus: unsigned request refused on /{} for keyed address {}", f.route, f.from);
    Err(SigRefusal(
        StatusCode::FORBIDDEN,
        format!(
            "{} requires a signed request: pass --sign-key <file> or set AMB_SIGN_KEY to its private key file",
            f.from
        ),
    ))
}

async fn send(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<SendBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    if let Some(refused) = forged_receipt(&b.from, &b.kind) {
        return refused;
    }
    if let Some(why) = b.key.as_deref().and_then(send_key_refusal) {
        return bad_request(&why);
    }
    // The sender only. Sending TO another machine is what a bus is for.
    let warning = match bind(&st, bearer.as_deref(), "send", &[&b.from]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    let signed_by = match check_signature(
        &st,
        &crate::sign::Fields {
            route: "send",
            from: &b.from,
            to: &b.to,
            kind: &b.kind,
            subject: &b.subject,
            body: &b.body,
            reply_to: &b.reply_to,
            receipt: b.receipt,
            key: b.key.as_deref().unwrap_or_default(),
            ..Default::default()
        },
        b.sig.as_deref(),
        b.signed_at,
    ) {
        Ok(by) => by,
        Err(refused) => return refused.into_response(),
    };
    let nm = NewMessage {
        from: b.from,
        to: b.to,
        kind: b.kind,
        subject: b.subject,
        body: b.body,
        reply_to: b.reply_to,
    };

    // Only now, past the binding and the signature: what a key was used for is its sender's to know.
    //
    // Store first, then push. If the process died between the two, the message is still on disk and
    // replays on the recipient's next connect. Pushing first would risk the opposite: a delivery
    // that no longer exists anywhere if the write then failed.
    let stored = {
        let store = st.store.lock().unwrap();
        let answering = Some((nm.reply_to.as_str(), b.key.as_deref()));
        if let Some(refused) = send_limit_refusal(&st, &store, bearer.as_deref(), "send", (&nm.from, &nm.to), answering) {
            return refused;
        }
        // A keyed send looks its key up first (a repeat is answered whatever the group is now), so the
        // group is checked there; any other send is refused here.
        if b.key.is_none() {
            match store.group_refusal(&nm.to) {
                Ok(Some(why)) => return bad_request(&why),
                Ok(None) => {}
                Err(e) => return server_error(e),
            }
        }
        let sent = match b.key.as_deref() {
            None => store.send_signed(&nm, b.receipt, signed_by.as_deref()),
            Some(key) => match store.send_keyed(&nm, b.receipt, signed_by.as_deref(), key) {
                Ok(KeyedSend::Stored(id)) => Ok(id),
                Ok(KeyedSend::Repeat(id)) => {
                    let first = store.by_id(&id).ok().flatten();
                    let known = match &first {
                        Some(m) => store.message_is_known(m).unwrap_or(true),
                        None => true,
                    };
                    let group = first.as_ref().is_some_and(|m| m.group_members.is_some());
                    return reply(repeat_report(&nm, &id, b.receipt, known, group), warning);
                }
                Ok(KeyedSend::Refused(why)) => return bad_request(&why),
                Ok(KeyedSend::Conflict(id)) => {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({"error": format!(
                            "this key was already used for message {id}, whose content is different; \
                             nothing was stored. Use a new key for a new message"
                        ), "id": id})),
                    )
                        .into_response()
                }
                Err(e) => Err(e),
            },
        };
        match sent {
            Ok(id) => match store.by_id(&id) {
                Ok(Some(m)) => m,
                Ok(None) => return server_error_msg("message vanished immediately after insert"),
                Err(e) => return server_error(e),
            },
            Err(e) => return server_error(e),
        }
    };
    let mut report = delivery_report(&st, &stored);
    if b.receipt {
        // Said back, so a client can tell this broker honoured the request: an older one ignores
        // the field, and a receipt that never comes looks like a recipient that never acked.
        report["receipt"] = serde_json::Value::Bool(true);
    }
    if b.key.is_some() {
        // Said back for the same reason: without it the sender believes in a guard it does not have.
        report["key"] = serde_json::Value::Bool(true);
    }
    reply(report, warning)
}

/// The answer to a repeated send: the shape `delivery_report` gives, about the message already
/// stored, with nothing pushed. `receipt` is true when the first send asked for one, which the
/// repeat had to match.
fn repeat_report(m: &NewMessage, id: &str, receipt: bool, known: bool, group: bool) -> serde_json::Value {
    let mut v = serde_json::json!({
        "id": id,
        "pushed_to": 0,
        "self_addressed": crate::store::addr_matches(&m.to, &m.from),
        "recipient_known": known,
        "note": format!("a repeat of message {id}, sent before with this key: nothing new was stored or sent"),
        "key": true,
        "repeat": true,
    });
    if receipt {
        v["receipt"] = true.into();
    }
    if group {
        v["group"] = true.into();
    }
    v
}

fn delivery_report(st: &AppState, stored: &Message) -> serde_json::Value {
    let pushed = deliver(st, stored);

    // `pushed_to: 0` is ambiguous, and it is the only number a sender sees. It means "nobody live
    // matched", which covers three very different situations: the recipient is offline and the
    // message queued (fine), the address is a typo (not fine), or a pattern or group matched the
    // sender and a sender is never echoed its own broadcast (fine, and invisible). A message to the
    // sender's own address is not the third: it is queued like any other.
    //
    // machine-b hit the third while probing its own inbox - self-send is what anyone reaches for first
    // to test delivery - and got the exact signature of a dead subscription three times while every
    // other indicator said healthy. Reporting *why* nothing was pushed costs one field and removes a
    // false alarm that reads as the precise failure this whole system exists to eliminate.
    let self_addressed = crate::store::reaches(stored, &stored.from);
    // "Queued, will be delivered on connect" is reassuring and WRONG when the recipient does not
    // exist: nothing will ever connect as that address, and the message is then stored, invisible to
    // every listing, and unreachable by forget or prune. A mistyped recipient must not be told the
    // same thing as a patient one.
    let known = st.store.lock().unwrap().message_is_known(stored).unwrap_or(true);
    let reason = if pushed > 0 {
        None
    } else if self_addressed && !stored.is_reminder() && !stored.is_to_self() {
        Some("a sender is never sent its own message; this is not a delivery failure".to_string())
    } else if known {
        Some("queued for a known address that is not currently subscribed; it will be delivered on connect".to_string())
    } else if stored.group_members.is_some() {
        Some(format!(
            "WARNING: no member of '{}' has a registration. The message is stored but nothing will \
             collect it. `agent-msg-bus orphans` lists mail in this state.",
            stored.to
        ))
    } else {
        Some(format!(
            "WARNING: no registration answers to '{}'. The message is stored but nothing will ever \
             collect it - check the spelling. `agent-msg-bus orphans` lists mail in this state.",
            stored.to
        ))
    };

    let mut report = serde_json::json!({
        "id": stored.id,
        "pushed_to": pushed,
        "self_addressed": self_addressed,
        "recipient_known": known,
        "note": reason,
    });
    if stored.group_members.is_some() {
        // Said back: a broker that predates groups stores mail to `group/<name>` for nobody and
        // says nothing, which this is how a client tells.
        report["group"] = serde_json::Value::Bool(true);
    }
    report
}

/// Push a stored message to the live sockets it reaches, and tell the waking-mail feeds. Shared by
/// `/send` and a firing timer, so a timer is delivered exactly as a message sent then would be.
fn deliver(st: &AppState, stored: &Message) -> usize {
    // Which live sockets should be pushed to? Not simply the ones whose own address matches `to`:
    // after a migration the successor's socket holds the NEW name while the message is addressed to
    // a name it inherited, so the match has to be made against every name the mailbox answers to.
    // See `Hub::deliver_to` for what the narrower version cost.
    //
    // A socket that joined a repo mailbox (`/sub?member_of=`) is also a target when the message
    // reaches that mailbox, and the frame names the mailbox it came from. Each socket is a target
    // once: its own name first, so a session that is a member of its own address is pushed once.
    let targets: Vec<(String, String)> = {
        let live = st.hub.live_members();
        let store = st.store.lock().unwrap();
        let reaches = |mailbox: &str| {
            store
                .names_for(mailbox)
                .map(|names| names.iter().any(|n| crate::store::reaches(stored, n)))
                .unwrap_or(false)
        };
        live.into_iter()
            .filter_map(|(addr, member_of)| {
                if reaches(&addr) {
                    return Some((addr.clone(), addr));
                }
                member_of.filter(|m| reaches(m)).map(|m| (addr, m))
            })
            .collect()
    };
    let pushed = st.hub.deliver_to(stored, &targets);
    // The waking-mail feeds: every registered mailbox the message reached, live or not, since a
    // launcher wants exactly the ones with nobody there. Worked out only while a feed is held.
    if st.hub.has_feeds() {
        let reached = st.store.lock().unwrap().reached_by_message(stored).unwrap_or_default();
        st.hub.notify_feeds(stored, &reached);
    }
    pushed
}

// ---- timers (Phase 11 piece C) ----------------------------------------------

/// Delivers held timers as they come due: a task that looks once a second, against the wall
/// clock, so a machine that slept or had its clock stepped still fires what is due when it wakes.
/// The first look is at once, so timers that came due while the broker was down fire on start.
///
/// `serve` starts it. A broker without it holds timers for ever and still answers `/health`, which
/// is why a test drives it through the real binary.
pub fn start_timers(st: AppState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            fire_timers(&st, time::OffsetDateTime::now_utc());
            send_answers(&st);
            report_entries(&st);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
}

/// Fires every timer due at `now` and delivers it as `/send` would. Returns how many fired.
pub fn fire_timers(st: &AppState, now: time::OffsetDateTime) -> usize {
    // The limit is asked again now: a timer set before an entry was removed is not delivered, and
    // neither is one for a group that has no members left. Dropped, not held, and said in the log.
    let allow = |store: &Store, t: &crate::store::Timer| -> Result<(), String> {
        if !st.auth.send_limit_applies(None, &t.from) {
            return Ok(());
        }
        match store.send_allowed(&t.from, &t.to) {
            Ok(v) => v,
            Err(e) => Err(e.to_string()),
        }
    };
    let (fired, dropped) = match st.store.lock().unwrap().fire_due_checked(now, &allow) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("agent-msg-bus: timers: {e}");
            return 0;
        }
    };
    for (t, why) in &dropped {
        eprintln!("agent-msg-bus: timer {} from {} to {} came due and was dropped: {why}", t.id, t.from, t.to);
    }
    for m in &fired {
        deliver(st, m);
    }
    fired.len()
}

/// Sends the answer of every list request the owner has decided at the host and whose asker has not
/// been told: one message from `broker/request` to the asker, stored and pushed here, by the broker,
/// which is the only writer of messages. The host commands only mark the request. Returns how many.
pub fn send_answers(st: &AppState) -> usize {
    let pending = match st.store.lock().unwrap().unanswered_requests() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("agent-msg-bus: list requests: {e}");
            return 0;
        }
    };
    let mut sent = 0;
    for req in pending {
        let (verdict, change) = if req.state == "approved" {
            ("approved", format!("{} {} {}", req.list, req.action, req.entry))
        } else {
            ("refused", format!("{} {} {}", req.list, req.action, req.entry))
        };
        let notice = NewMessage {
            from: crate::store::REQUEST_FROM.into(),
            to: req.asker.clone(),
            kind: "fyi".into(),
            subject: format!("request {} {verdict}: {change}", req.id),
            body: format!(
                "Your request {} was {verdict} by the owner.\nlist: {}\naction: {}\nentry: {}\n{}",
                req.id,
                req.list,
                req.action,
                req.entry,
                if verdict == "approved" { "The list has changed." } else { "The list was not changed." }
            ),
            reply_to: String::new(),
        };
        let stored = st.store.lock().unwrap().answer_request(&req, &notice);
        match stored {
            Ok(Some(m)) => {
                deliver(st, &m);
                sent += 1;
            }
            Ok(None) => {}
            Err(e) => eprintln!("agent-msg-bus: could not answer request {}: {e}", req.id),
        }
    }
    sent
}

/// The most entries one report names; the rest are counted.
const REPORT_LINES: usize = 50;

/// Tells the `--requests-to` address of every entry that has appeared on a send list or a group, one
/// message for all of them, however they got there (D109 (a)): an approval that skipped the owner's
/// confirmation prompt is seen by someone. With no address nothing is sent or marked, so an address
/// named later is told of what is there. Returns how many entries.
pub fn report_entries(st: &AppState) -> usize {
    let Some(to) = st.auth.requests_to() else { return 0 };
    let notice = |new: &[crate::store::NewEntry]| entries_notice(to, new);
    let stored = st.store.lock().unwrap().report_entries(to, &notice);
    match stored {
        Ok(Some((m, n))) => {
            deliver(st, &m);
            n
        }
        Ok(None) => 0,
        Err(e) => {
            eprintln!("agent-msg-bus: could not report new list entries: {e}");
            0
        }
    }
}

fn entries_notice(to: &str, new: &[crate::store::NewEntry]) -> NewMessage {
    let mut body = String::from(
        "These entries were added to a send list or a group. Check that the owner approved each one.\n\n",
    );
    for e in new.iter().take(REPORT_LINES) {
        let how = match &e.request {
            Some((id, asker)) => format!("approved request {id}, asked by {asker}"),
            None => "added at the host, no request".into(),
        };
        body.push_str(&format!("- {} {} ({}): {how}\n", e.list, e.entry, e.added_at));
    }
    if new.len() > REPORT_LINES {
        body.push_str(&format!("and {} more: `agent-msg-bus group list` shows every entry\n", new.len() - REPORT_LINES));
    }
    body.push_str(
        "\nTo take one off, on the broker's host:\nagent-msg-bus group remove <list> <entry>\n",
    );
    NewMessage {
        from: crate::store::REQUEST_FROM.into(),
        to: to.into(),
        kind: "request".into(),
        subject: format!("list entries added: {}", new.len()),
        body,
        reply_to: String::new(),
    }
}

/// The longest a timer can be set ahead. A guard against a mistyped year, not a policy.
const TIMER_MAX_AHEAD: time::Duration = time::Duration::days(400);

/// When a timer set at `now` comes due: `at`, an RFC 3339 time that names its zone, or `in_secs`
/// from now on the broker's clock. Exactly one. A time more than a minute past is refused, since
/// it is most likely a time zone written wrong; one more than 400 days ahead, since it is most
/// likely a year written wrong.
pub fn due_at(
    at: Option<&str>,
    in_secs: Option<u64>,
    now: time::OffsetDateTime,
) -> Result<time::OffsetDateTime, String> {
    let due = match (at, in_secs) {
        (Some(a), None) => {
            let t = time::OffsetDateTime::parse(a, &time::format_description::well_known::Rfc3339)
                .map_err(|e| {
                    format!(
                        "`{a}` is not a time with its zone, like 2026-11-16T15:00:00Z or \
                         2026-11-16T17:00:00+02:00 ({e})"
                    )
                })?
                .to_offset(time::UtcOffset::UTC);
            if t < now - time::Duration::minutes(1) {
                return Err(format!("`{a}` is in the past (the broker's clock says {})", crate::store::ts_of(now)));
            }
            t
        }
        (None, Some(s)) => {
            let secs = i64::try_from(s).unwrap_or(i64::MAX).min(TIMER_MAX_AHEAD.whole_seconds() + 1);
            now + time::Duration::seconds(secs)
        }
        _ => return Err("give exactly one of `at` and `in_secs`".into()),
    };
    if due > now + TIMER_MAX_AHEAD {
        return Err("that is more than 400 days ahead; check the year".into());
    }
    Ok(due)
}

#[derive(Deserialize)]
pub struct TimerBody {
    pub from: String,
    pub to: String,
    #[serde(default = "default_kind")]
    pub kind: String,
    pub subject: String,
    #[serde(default)]
    pub body: String,
    #[serde(default)]
    pub reply_to: String,
    #[serde(default)]
    pub at: Option<String>,
    #[serde(default)]
    pub in_secs: Option<u64>,
    /// Signed senders: the hex Ed25519 signature over this request, and the Unix time (seconds) it
    /// was made at. Both or neither. See `crate::sign` and docs/usage.md.
    #[serde(default)]
    pub sig: Option<String>,
    #[serde(default)]
    pub signed_at: Option<i64>,
}

/// Hold a message until a time. A route of its own rather than a field on `/send`: a broker that
/// predates timers answers 404 here, where it would ignore an unknown field on `/send` and deliver
/// at once, which is silently wrong.
async fn set_timer(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<TimerBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    if let Some(refused) = forged_receipt(&b.from, &b.kind) {
        return refused;
    }
    let warning = match bind(&st, bearer.as_deref(), "timer", &[&b.from]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    let in_secs = b.in_secs.map(|s| s.to_string()).unwrap_or_default();
    let signed_by = match check_signature(
        &st,
        &crate::sign::Fields {
            route: "timer",
            from: &b.from,
            to: &b.to,
            kind: &b.kind,
            subject: &b.subject,
            body: &b.body,
            reply_to: &b.reply_to,
            at: b.at.as_deref().unwrap_or_default(),
            in_secs: &in_secs,
            ..Default::default()
        },
        b.sig.as_deref(),
        b.signed_at,
    ) {
        Ok(by) => by,
        Err(refused) => return refused.into_response(),
    };
    let now = time::OffsetDateTime::now_utc();
    let due = match due_at(b.at.as_deref(), b.in_secs, now) {
        Ok(t) => t,
        Err(why) => return bad_request(&why),
    };
    let kind = if b.kind.eq_ignore_ascii_case("timer") { "timer".to_string() } else { b.kind };
    let limited = send_limit_refusal(&st, &st.store.lock().unwrap(), bearer.as_deref(), "timer", (&b.from, &b.to), None);
    if let Some(refused) = limited {
        return refused;
    }
    let nm = NewMessage { from: b.from, to: b.to, kind, subject: b.subject, body: b.body, reply_to: b.reply_to };
    let due_ts = crate::store::ts_of(due);
    let store = st.store.lock().unwrap();
    // A timer to a group is refused now if the group is unknown or empty, as a send would be; its
    // members are taken when it comes due.
    match store.group_refusal(&nm.to) {
        Ok(Some(why)) => return bad_request(&why),
        Ok(None) => {}
        Err(e) => return server_error(e),
    }
    let group = crate::store::is_group_address(&nm.to);
    // As `/send` does, now rather than when it fires: a reminder to a mistyped address would
    // otherwise be found out hours later, in a mailbox nobody reads.
    let known = group || store.recipient_is_known(&nm.to).unwrap_or(true);
    let note = (!known).then(|| {
        format!(
            "WARNING: no registration answers to '{}'. The timer is held, but when it comes due \
             nothing will collect it - check the spelling. Cancel it with --cancel.",
            nm.to
        )
    });
    match store.set_timer_signed(&nm, &due_ts, now, signed_by.as_deref()) {
        Ok(id) => {
            let mut v = serde_json::json!({"id": id, "due": due_ts, "recipient_known": known, "note": note});
            if group {
                v["group"] = serde_json::Value::Bool(true);
            }
            reply(v, warning)
        }
        Err(e) => server_error(e),
    }
}

/// Timers an address set, or that are held for it, bodies included: the read limit covers it.
async fn timers(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let Some(addr) = q.get("addr") else { return bad_request("addr is required") };
    if let Err(why) = bind_read(&st, bearer.as_deref(), "timers", addr) {
        return forbidden(&why);
    }
    match st.store.lock().unwrap().timers_for(addr) {
        Ok(t) => Json(serde_json::json!({"addr": addr, "timers": t})).into_response(),
        Err(e) => server_error(e),
    }
}

#[derive(Deserialize)]
pub struct CancelTimerBody {
    /// The address that set the timer.
    pub addr: String,
    pub id: String,
    /// Signature (hex) over this request and the Unix time (seconds) it was made at, for an
    /// address with a key. Both or neither. See `crate::sign` and docs/usage.md.
    #[serde(default)]
    pub sig: Option<String>,
    #[serde(default)]
    pub signed_at: Option<i64>,
}

/// Drop a held timer. Only by the address that set it, which the token binding covers.
async fn cancel_timer(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<CancelTimerBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let warning = match bind(&st, bearer.as_deref(), "timer/cancel", &[&b.addr]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    if let Err(refused) = check_signature(
        &st,
        &crate::sign::Fields { route: "timer/cancel", from: &b.addr, target: &b.id, ..Default::default() },
        b.sig.as_deref(),
        b.signed_at,
    ) {
        return refused.into_response();
    }
    match st.store.lock().unwrap().cancel_timer(&b.id, &b.addr) {
        Ok(true) => reply(serde_json::json!({"cancelled": b.id}), warning),
        Ok(false) => not_found(&format!(
            "no held timer {} set by {}: it may have fired already, or another address set it",
            b.id, b.addr
        )),
        Err(e) => server_error(e),
    }
}

#[derive(Deserialize)]
pub struct AckBody {
    pub addr: String,
    pub up_to_id: String,
    /// The acking session's own address. Optional. It leaves that session's socket out of the
    /// `cursor` frames its ack makes (it knows what it acked), and it is recorded as `handled_by` on
    /// each drained copy the ack is the first to pass.
    #[serde(default)]
    pub by: Option<String>,
}

async fn ack(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<AckBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    // An ack is cumulative, so acking another machine's mailbox empties it.
    // `by` is recorded on the copies the ack passes and shown to other sessions, so it is bound too.
    let bound: Vec<&str> = std::iter::once(b.addr.as_str()).chain(b.by.as_deref()).collect();
    let warning = match bind(&st, bearer.as_deref(), "ack", &bound) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    // Answered before the store sees it: a malformed cursor is a bad request, and saying so with
    // 400 is what tells the caller to fix the call rather than retry it.
    if let Some(why) = crate::store::cursor_refusal(&b.addr, &b.up_to_id) {
        return bad_request(&why);
    }
    note_activity(&st, &b.addr, None);
    let store = st.store.lock().unwrap();
    // Separate status from the malformed-cursor case: a client can tell "I sent nonsense" from
    // "that mailbox does not exist", and the second is the one that means a typo'd address.
    match store.unknown_mailbox_refusal(&b.addr) {
        Ok(Some(why)) => return not_found(&why),
        Err(e) => return server_error(e),
        Ok(None) => {}
    }
    let owner = store.mailbox_of(&b.addr).unwrap_or_else(|_| b.addr.clone());
    let before = store.cursor_of(&owner).unwrap_or_default();
    let receipts = match store.ack_by(&b.addr, &b.up_to_id, b.by.as_deref()) {
        Ok(made) => made,
        Err(e) => return server_error(e),
    };
    let after = store.cursor_of(&owner).unwrap_or_default();
    // Pushed after the store is let go: `deliver` takes the same lock. The receipts are already
    // stored, so a sender that is not connected finds them on its next read.
    drop(store);
    for r in &receipts {
        deliver(&st, r);
    }
    if after > before {
        announce_cursor(&st, &owner, &after, b.by.as_deref());
    }
    reply(serde_json::json!({"ok": true}), warning)
}

/// Tell every live member of the mailbox `owner` that its cursor moved to `up_to`, except the
/// session that acked (`by`). A member is a socket that subscribed with `member_of` naming this
/// mailbox, or an alias of it. Only a move is announced, so a repeated ack is quiet.
fn announce_cursor(st: &AppState, owner: &str, up_to: &str, by: Option<&str>) {
    let members: Vec<(String, String)> = {
        let live = st.hub.live_members();
        let store = st.store.lock().unwrap();
        live.into_iter()
            .filter_map(|(addr, m)| Some((addr, m?)))
            .filter(|(addr, m)| Some(addr.as_str()) != by && store.mailbox_of(m).as_deref().ok() == Some(owner))
            .collect()
    };
    for (addr, mailbox) in members {
        st.hub.send_cursor(&[addr], &mailbox, up_to);
    }
}

/// What a refusal of a sender's change travels as: the status says whose move it is.
fn refusal_response(why: &Refusal) -> Response {
    let status = match why {
        Refusal::NotFound => StatusCode::NOT_FOUND,
        Refusal::Timer | Refusal::OtherRecipient | Refusal::NoGroup(_) => StatusCode::BAD_REQUEST,
        Refusal::NotSender => StatusCode::FORBIDDEN,
        Refusal::Acked | Refusal::Withdrawn => StatusCode::CONFLICT,
    };
    (status, Json(serde_json::json!({"error": why.to_string()}))).into_response()
}

#[derive(Deserialize)]
pub struct WithdrawBody {
    /// The address that sent the message; the token binding covers it as it does for `/send`.
    pub from: String,
    pub id: String,
    /// Signed senders: the hex Ed25519 signature over this request, and the Unix time (seconds) it
    /// was made at. Both or neither. See `crate::sign` and docs/usage.md.
    #[serde(default)]
    pub sig: Option<String>,
    #[serde(default)]
    pub signed_at: Option<i64>,
}

/// Take back a message its recipient has not acked. Only by the address that sent it. Asking again
/// for one already withdrawn answers 200 with `already: true`.
async fn withdraw(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<WithdrawBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let warning = match bind(&st, bearer.as_deref(), "withdraw", &[&b.from]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    if let Err(refused) = check_signature(
        &st,
        &crate::sign::Fields { route: "withdraw", from: &b.from, target: &b.id, ..Default::default() },
        b.sig.as_deref(),
        b.signed_at,
    ) {
        return refused.into_response();
    }
    let done = st.store.lock().unwrap().withdraw(&b.id, &b.from);
    match done {
        Ok(Ok(newly)) => reply(serde_json::json!({"withdrawn": b.id, "already": !newly}), warning),
        Ok(Err(why)) => refusal_response(&why),
        Err(e) => server_error(e),
    }
}

#[derive(Deserialize)]
pub struct ReplaceBody {
    #[serde(flatten)]
    pub msg: SendBody,
    /// The id of the message this one takes the place of.
    pub replaces: String,
}

/// Withdraw a message and send its replacement in one step, so the recipient is never left with
/// both or neither. A route of its own, not a field on `/send`: a broker that predates it answers
/// 404 here, where it would ignore the field on `/send` and deliver a second message beside the
/// first.
async fn replace(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<ReplaceBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let m = b.msg;
    if let Some(refused) = forged_receipt(&m.from, &m.kind) {
        return refused;
    }
    let warning = match bind(&st, bearer.as_deref(), "replace", &[&m.from]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    // Verified afresh: the new message is marked by THIS request's signature or not at all, never
    // by the message it replaces.
    let signed_by = match check_signature(
        &st,
        &crate::sign::Fields {
            route: "replace",
            from: &m.from,
            to: &m.to,
            kind: &m.kind,
            subject: &m.subject,
            body: &m.body,
            reply_to: &m.reply_to,
            receipt: m.receipt,
            target: &b.replaces,
            ..Default::default()
        },
        m.sig.as_deref(),
        m.signed_at,
    ) {
        Ok(by) => by,
        Err(refused) => return refused.into_response(),
    };
    let limited = send_limit_refusal(&st, &st.store.lock().unwrap(), bearer.as_deref(), "replace", (&m.from, &m.to), None);
    if let Some(refused) = limited {
        return refused;
    }
    let nm = NewMessage { from: m.from, to: m.to, kind: m.kind, subject: m.subject, body: m.body, reply_to: m.reply_to };
    let stored = {
        let store = st.store.lock().unwrap();
        let made = match store.replace_signed(&b.replaces, &nm, m.receipt, signed_by.as_deref()) {
            Ok(made) => made,
            Err(e) => return server_error(e),
        };
        let id = match made {
            Ok(id) => id,
            Err(why) => return refusal_response(&why),
        };
        match store.by_id(&id) {
            Ok(Some(stored)) => stored,
            Ok(None) => return server_error_msg("message vanished immediately after insert"),
            Err(e) => return server_error(e),
        }
    };
    let mut report = delivery_report(&st, &stored);
    report["replaces"] = serde_json::Value::String(b.replaces);
    report["receipt"] = serde_json::Value::Bool(m.receipt);
    reply(report, warning)
}

/// Where a message stands, asked by the address that sent it: one of unread, acked, withdrawn,
/// replaced (with `replaced_by`).
async fn status(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let (Some(id), Some(from)) = (q.get("id"), q.get("from")) else {
        return bad_request("id and from are required");
    };
    let warning = match bind(&st, bearer.as_deref(), "status", &[from]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    let found = st.store.lock().unwrap().status(id, from);
    let state = match found {
        Ok(Ok(state)) => state,
        Ok(Err(why)) => return refusal_response(&why),
        Err(e) => return server_error(e),
    };
    let mut v = serde_json::json!({"id": id, "state": state.as_str()});
    if let crate::store::State::Replaced { by } = state {
        v["replaced_by"] = serde_json::Value::String(by);
    }
    reply(v, warning)
}

/// Read stored history. Does **not** consume or advance a cursor — this is recovery, not delivery.
async fn messages(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let Some(addr) = q.get("addr") else {
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": "addr is required"})))
            .into_response();
    };
    // Before `note_activity`: a read that is refused must not hold off the mailbox's drain.
    if let Err(why) = bind_read(&st, bearer.as_deref(), "messages", addr) {
        return forbidden(&why);
    }
    // Refused here for the same reason a bad cursor is refused before `ack`: `since` is compared as
    // text against ids, so a wrong shape does not narrow the read — it matches every row and returns
    // the whole history looking like a filtered one. Answered as the client error it is, not as a
    // 500, so the caller corrects the argument instead of retrying.
    if let Some(s) = q.get("since") {
        if let Some(why) = crate::store::since_refusal(s) {
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": why})))
                .into_response();
        }
    }
    note_activity(&st, addr, None);
    let since = q.get("since").map(|s| s.as_str());
    let limit = q.get("limit").and_then(|s| s.parse::<usize>().ok()).unwrap_or(20);

    // `unread=1`: what the cursor says is pending, rather than the stored log. OLDEST first,
    // because acks are cumulative: showing the newest `limit` and acking the last of them would
    // skip the older ones nobody saw. `"unread": true` in the reply is how a client knows the flag
    // was honoured. An older broker ignores the parameter and returns the log, and the client
    // refuses that rather than printing it as unread.
    if matches!(q.get("unread").map(|s| s.as_str()), Some("1") | Some("true")) {
        if since.is_some() {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "unread and since are exclusive: unread already starts at the cursor"})),
            )
                .into_response();
        }
        let store = st.store.lock().unwrap();
        // No registration means no cursor, and a missing cursor reads as the beginning, so every
        // message the name ever matched would come back labelled unread.
        match store.unknown_mailbox_refusal(addr) {
            // The store's reason is about acking, so a read gives its own.
            Ok(Some(_)) => {
                return not_found(&format!(
                    "no registration answers to '{addr}', so it has no reading position and nothing can be \
                     called unread. Check the address, or `read` it without --unread for the stored log."
                ))
            }
            Ok(None) => {}
            Err(e) => return server_error(e),
        }
        return match store.pending_for(addr) {
            Ok(mut v) => {
                let total = v.len();
                v.truncate(limit);
                Json(serde_json::json!({"messages": v, "unread": true, "total": total})).into_response()
            }
            Err(e) => server_error(e),
        };
    }

    // `drained=1`: every copy the broker made when it drained `addr`'s mail, acked or not. The reply
    // says `"drained": true` so a client can tell this broker honoured it: an older one ignores the
    // parameter and returns the log, and the client refuses that.
    if matches!(q.get("drained").map(|s| s.as_str()), Some("1") | Some("true")) {
        return match st.store.lock().unwrap().drained_copies(addr, limit) {
            Ok(v) => Json(serde_json::json!({"messages": v, "drained": true})).into_response(),
            Err(e) => server_error(e),
        };
    }

    match st.store.lock().unwrap().history(addr, since, limit) {
        Ok(v) => Json(serde_json::json!({"messages": v})).into_response(),
        Err(e) => server_error(e),
    }
}

/// UTC cutoff `n` hours ago, in the same string form as `registered_at`.
fn cutoff_hours_ago(hours: i64) -> String {
    let t = time::OffsetDateTime::now_utc() - time::Duration::hours(hours);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.000Z",
        t.year(),
        t.month() as u8,
        t.day(),
        t.hour(),
        t.minute(),
        t.second()
    )
}

/// Forget provisional addresses that have aged out and hold no live socket.
///
/// Returns what it removed so the caller can log it.
pub fn sweep_provisional(st: &AppState, provisional_hours: i64) -> Vec<String> {
    let cutoff = cutoff_hours_ago(provisional_hours);
    let store = st.store.lock().unwrap();
    let candidates = match store.stale_provisional(&cutoff) {
        Ok(v) => v,
        Err(_) => return Vec::new(),
    };
    let mut removed = Vec::new();
    for a in candidates {
        // A live socket outranks any clock, exactly as it outranks the stored flag in `peers`.
        if st.hub.is_live(&a) {
            continue;
        }
        // A retire that fails, or that finds nothing to remove, is simply not a removal. There is no
        // other arm to write, which is why this is `if let` rather than a `match` with an empty one.
        if let Ok((true, stranded)) = store.retire(&a) {
            if stranded > 0 {
                // Must never be silent. `stale_provisional` refuses anything holding unread
                // mail, so this should be unreachable - which is exactly why it is worth
                // shouting about if it ever happens.
                //
                // The earlier version of this comment named the *wrong* reason: it credited the
                // traffic guard, which only covered stranding by accident, because it happened
                // to match wildcards too. Narrowing that guard correctly would have made this
                // branch live again had `has_pending` not been added alongside it. A comment
                // asserting unreachability is load-bearing - it is what the next person checks
                // instead of re-deriving - so it has to name the predicate that actually
                // guarantees it.
                println!(
                    "sweep: WARNING forgot {a} and STRANDED {stranded} undelivered message(s) - see `agent-msg-bus orphans`"
                );
            }
            removed.push(a);
        }
    }
    removed
}

/// Run `sweep_provisional` on a timer for the life of the broker.
///
/// **Why this exists.** `provisional_hours` used to be reachable only through `/prune`, a command
/// nobody runs — so "expires in hours" described an intention with nothing driving it, and 26
/// entries were found still registered up to 35 hours later. That is the same shape as
/// `RestartCount=999` never firing: a setting that reads as a guarantee, with no mechanism behind
/// it. Found by machine-a/homelab.8e13fdc7 reading the source rather than the behaviour, after this
/// repo had already written that pattern down as its recurring failure mode and then reproduced it.
pub fn spawn_sweeper(state: AppState, every_minutes: u64, provisional_hours: i64) {
    tokio::spawn(async move {
        let mut tick =
            tokio::time::interval(std::time::Duration::from_secs(every_minutes.max(1) * 60));
        loop {
            tick.tick().await;
            let removed = sweep_provisional(&state, provisional_hours);
            if !removed.is_empty() {
                // Say what it did. A janitor that works silently is indistinguishable from one that
                // does not run, which is the whole reason this was missed.
                println!(
                    "sweep: forgot {} provisional address(es) older than {provisional_hours}h: {}",
                    removed.len(),
                    removed.join(", ")
                );
            }
        }
    });
}

/// Drain every session address that has had no live socket for `grace`, at wall-clock time `now`.
/// Returns the addresses it drained, for the log.
///
/// `now` is a parameter so a test can say what time it is. It is wall-clock UTC and compared with
/// the disconnect times the store holds, never an `Instant`, which keeps counting through a
/// suspend (docs/plan.md, "`Instant` keeps counting while the machine is suspended"): a broker on
/// a machine that slept must still drain what is due when it wakes.
///
/// The store lock is held from the liveness check to the end of each drain, so a session cannot
/// reconnect in between: a reconnect that wins the lock first is live and skipped, and one that
/// loses it takes its name back afterwards. The copies are pushed once the lock is let go, as
/// `deliver` takes it too.
pub fn sweep_drains(st: &AppState, now: time::OffsetDateTime, grace: Duration) -> Vec<String> {
    let cutoff = crate::store::ts_of(now - time::Duration::try_from(grace).unwrap_or(time::Duration::MAX));
    let mut done = Vec::new();
    let mut copies = Vec::new();
    {
        let store = st.store.lock().unwrap();
        // An address nobody has a socket on and that has no clock (the broker restarted under it)
        // starts one now.
        if let Err(e) = store.stamp_unstamped(now, &|a| st.hub.is_live(a)) {
            eprintln!("agent-msg-bus: drain: {e}");
            return done;
        }
        let due = match store.drain_due(&cutoff) {
            Ok(d) => d,
            Err(e) => {
                eprintln!("agent-msg-bus: drain: {e}");
                return done;
            }
        };
        for addr in due {
            if st.hub.is_live(&addr) {
                continue;
            }
            match store.drain_session(&addr, now) {
                Ok(made) => {
                    println!("drain: {addr} gone past the grace; {} unread message(s) moved to its repo mailbox", made.len());
                    copies.extend(made);
                    done.push(addr);
                }
                Err(e) => eprintln!("agent-msg-bus: could not drain {addr}: {e}"),
            }
        }
    }
    for c in &copies {
        deliver(st, c);
    }
    done
}

/// Run `sweep_drains` for the life of the broker, with `grace` as the time a session may be gone.
///
/// It looks every half grace, at most once a minute and at least every 100 ms (so a test can use a
/// grace of a second). `Delay`, so a machine that slept does not get a burst of catch-up ticks: one
/// look after waking is what is needed, and it compares wall-clock times.
pub fn spawn_drainer(state: AppState, grace: Duration) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let every = (grace / 2).clamp(Duration::from_millis(100), Duration::from_secs(60));
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            sweep_drains(&state, time::OffsetDateTime::now_utc(), grace);
        }
    })
}

/// Parse a length of time written `<number><unit>`, the unit one of `ms`, `s`, `m`, `h`: `90s`,
/// `30m`, `2h`. A bare number is refused, since it does not say what it counts, and so is zero.
pub fn parse_duration(s: &str) -> Result<Duration, String> {
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (num, unit) = s.split_at(split);
    let n: u64 = num.parse().map_err(|_| format!("`{s}` is not a time: write a whole number and a unit, like 30m, 90s, 2h or 1500ms"))?;
    let d = match unit {
        "ms" => Duration::from_millis(n),
        "s" => Duration::from_secs(n),
        "m" => Duration::from_secs(n.saturating_mul(60)),
        "h" => Duration::from_secs(n.saturating_mul(3600)),
        "" => return Err(format!("`{s}` has no unit: write {s}s, {s}m or {s}h")),
        other => return Err(format!("`{other}` is not a unit of time here: use ms, s, m or h")),
    };
    if d.is_zero() {
        return Err("a time of zero would drain a session the moment it disconnected".into());
    }
    Ok(d)
}

/// Mail addressed to something no registration answers to — storage with no owner.
async fn orphans(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let limit = q.get("limit").and_then(|s| s.parse::<usize>().ok()).unwrap_or(50);
    // The sender's machine counts as well as the recipient's: an orphan is usually a mistyped
    // recipient, and the one who can fix that is the sender.
    let own = |m: &Message| {
        [&m.to, &m.from].iter().any(|a| st.auth.mismatch(bearer.as_deref(), a).is_none())
    };
    // Left out before the limit counts, or a limited reader is shown fewer than there are.
    let limited = st.auth.read_binding(bearer.as_deref()) == Binding::Enforce;
    let found = st.store.lock().unwrap().orphaned_messages_where(limit, |m| !limited || own(m));
    match found.map(|mut v| {
        keep_own(&st, bearer.as_deref(), "orphans", &mut v, own);
        v
    }) {
        Ok(v) => Json(serde_json::json!({"orphans": v})).into_response(),
        Err(e) => server_error(e),
    }
}

#[derive(Deserialize)]
pub struct DeleteOrphanBody {
    pub id: String,
}

/// Delete a stored message. Scoped to orphans deliberately: this is the only way to clear mail with
/// no owner, and it must not become a general "delete anyone's message" facility.
async fn delete_orphan(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<DeleteOrphanBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let store = st.store.lock().unwrap();
    let msg = match store.by_id(&b.id) {
        Ok(Some(m)) => m,
        Ok(None) => {
            return (StatusCode::NOT_FOUND, Json(serde_json::json!({"error": "no such message"})))
                .into_response()
        }
        Err(e) => return server_error(e),
    };
    // Bound to the machine the mail was for: an orphan has no owner, but it has an address.
    let warning = match bind(&st, bearer.as_deref(), "orphans/delete", &[&msg.to]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    if store.message_is_known(&msg).unwrap_or(true) {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": format!("{} has a registration; this message is not orphaned", msg.to)
            })),
        )
            .into_response();
    }
    match store.delete_message(&b.id) {
        Ok(deleted) => reply(serde_json::json!({"deleted": deleted, "to": msg.to}), warning),
        Err(e) => server_error(e),
    }
}

#[derive(Deserialize)]
pub struct PruneBody {
    #[serde(default = "default_prune_days")]
    pub older_than_days: i64,
    /// Provisional addresses expire on a much shorter clock — see the note in `prune`.
    #[serde(default = "default_provisional_hours")]
    pub provisional_hours: i64,
    /// Defaults to a dry run. Deleting registrations is not something to do by accident.
    #[serde(default = "default_true")]
    pub dry_run: bool,
}

fn default_prune_days() -> i64 {
    7
}
fn default_provisional_hours() -> i64 {
    6
}
fn default_true() -> bool {
    true
}

async fn prune(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<PruneBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let cutoff = time::OffsetDateTime::now_utc() - time::Duration::days(b.older_than_days);
    let cutoff_ts = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.000Z",
        cutoff.year(),
        cutoff.month() as u8,
        cutoff.day(),
        cutoff.hour(),
        cutoff.minute(),
        cutoff.second()
    );

    // Provisional addresses - rows nothing has registered (see `Store::register`) - expire in hours
    // rather than days. Nothing claimed them, so there is nothing to lose by forgetting them.
    let pcut = time::OffsetDateTime::now_utc() - time::Duration::hours(b.provisional_hours);
    let provisional_cutoff = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.000Z",
        pcut.year(),
        pcut.month() as u8,
        pcut.day(),
        pcut.hour(),
        pcut.minute(),
        pcut.second()
    );

    let store = st.store.lock().unwrap();
    let candidates = match store.stale_registrations(&cutoff_ts) {
        Ok(v) => v,
        Err(e) => return server_error(e),
    };
    let provisional = match store.stale_provisional(&provisional_cutoff) {
        Ok(v) => v,
        Err(e) => return server_error(e),
    };
    // Never touch an address with a live socket, whatever its registration timestamp says.
    let mut targets: Vec<String> = candidates
        .into_iter()
        .map(|r| r.addr)
        .chain(provisional)
        .filter(|a| !st.hub.is_live(a))
        .collect();
    targets.sort();
    targets.dedup();
    keep_own(&st, bearer.as_deref(), "prune", &mut targets, |a| {
        st.auth.mismatch(bearer.as_deref(), a).is_none()
    });

    if b.dry_run {
        return Json(serde_json::json!({
            "dry_run": true, "cutoff": cutoff_ts, "would_forget": targets
        }))
        .into_response();
    }
    let mut done = Vec::new();
    for a in targets {
        if store.forget(&a).unwrap_or(false) {
            done.push(a);
        }
    }
    Json(serde_json::json!({"dry_run": false, "cutoff": cutoff_ts, "forgot": done})).into_response()
}

#[derive(Deserialize)]
pub struct MigrateBody {
    pub from: String,
    pub to: String,
}

async fn migrate(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<MigrateBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    if let Some(refused) = reserved_name(&b.from).or_else(|| reserved_name(&b.to)) {
        return refused;
    }
    // Both ends: out of another machine's mailbox takes its mail, and into another machine's name
    // plants a mailbox and a cursor there.
    let warning = match bind(&st, bearer.as_deref(), "migrate", &[&b.from, &b.to]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    if b.from == b.to {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "from and to are the same address"})),
        )
            .into_response();
    }
    // Refuse while the source still has a live socket. Migrating a mailbox out from under a working
    // session would give two addresses one queue and let each consume the other's mail — the same
    // shape as the old bus's machine-wide whoami file.
    if st.hub.is_live(&b.from) {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": format!("{} still has a live subscriber; disconnect it first", b.from)
            })),
        )
            .into_response();
    }
    match st.store.lock().unwrap().migrate(&b.from, &b.to) {
        Ok((pending, adopted)) => reply(
            serde_json::json!({
                "from": b.from, "to": b.to, "pending_now": pending, "adopted_cursor": adopted
            }),
            warning,
        ),
        Err(e) => server_error(e),
    }
}

#[derive(Deserialize)]
pub struct ForgetBody {
    pub addr: String,
}

async fn forget(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<ForgetBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let warning = match bind(&st, bearer.as_deref(), "forget", &[&b.addr]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    // Refuse while a socket is live, so this cannot be used to yank an address out from under a
    // working session.
    if st.hub.is_live(&b.addr) {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": format!("{} has a live subscriber; disconnect it first", b.addr)
            })),
        )
            .into_response();
    }
    let store = st.store.lock().unwrap();
    // Retiring an address ORPHANS anything still addressed to it: the messages stay in storage with
    // no registration to collect them, invisible to `peers` and unreachable by `forget` afterwards.
    // Found by noticing machine-a/homelab.build in the orphan list - mail stranded by an earlier forget
    // in this very session. Say it at the moment of the decision, when it can still be reconsidered.
    // `pending_owned_by`, not `pending_for`: retiring a name that is only an alias strands nothing,
    // because the alias goes on resolving and the mail goes on arriving at the mailbox that owns it.
    // Counting the resolved backlog here would report the successor's whole unread mail as orphaned
    // by an operation that orphaned none of it, and send the operator to `orphans`, which correctly
    // lists nothing.
    let stranded = store.pending_owned_by(&b.addr).map(|v| v.len()).unwrap_or(0);
    match store.forget(&b.addr) {
        Ok(existed) => reply(
            serde_json::json!({
                "forgotten": existed,
                "orphaned": stranded,
                "note": if stranded > 0 {
                    Some(format!(
                        "{stranded} undelivered message(s) for {} are now orphaned - no \
                         registration will collect them. `agent-msg-bus orphans` lists them.",
                        b.addr
                    ))
                } else {
                    None
                },
            }),
            warning,
        ),
        Err(e) => server_error(e),
    }
}

#[derive(Serialize)]
struct PeersOut {
    live: Vec<String>,
    known: Vec<KnownPeer>,
}

#[derive(Serialize)]
struct KnownPeer {
    addr: String,
    /// The client build this address last registered with; empty means it registered before
    /// versions were on the wire.
    version: String,
    machine: String,
    repo: String,
    cwd: String,
    live: bool,
    pending: usize,
    /// Other names this address answers to, from migrations. Surfaced so a mailbox that has
    /// inherited an identity is visible as such rather than being a hidden routing rule.
    aliases: Vec<String>,
}

/// The kinds `/pending` counts when the request names none: the ones the inbox mod wakes for.
const WAKING_KINDS: &str = "request,blocking,timer,job";

/// The `machine` and `kinds` a pending query or feed asks for: the machine the token is keyed
/// under unless it names another, and the waking kinds unless it names others.
fn pending_scope(st: &AppState, presented: Option<&str>, q: &HashMap<String, String>) -> (String, Vec<String>) {
    let machine = match q.get("machine").filter(|m| !m.is_empty()) {
        Some(m) => m.clone(),
        None => presented.and_then(|t| st.auth.machine_for(t)).unwrap_or_default().to_string(),
    };
    let kinds = q
        .get("kinds")
        .map(|s| s.as_str())
        .unwrap_or(WAKING_KINDS)
        .split(',')
        .map(|k| k.trim().to_string())
        .filter(|k| !k.is_empty())
        .collect();
    (machine, kinds)
}

/// A feed of one machine's waking mail as it arrives (Phase 11 piece B): one text frame per message
/// and address reached, `{address, id, kind, ts}`, never a subject or a body. For a launcher that
/// stays connected; it catches up with `/pending` on each connect, since nothing is replayed.
///
/// It claims no address and reads no mailbox, so the mailbox's owner can still subscribe, nothing
/// is marked delivered, and no address looks live because a feed is held.
async fn pending_sub(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    ws: WebSocketUpgrade,
) -> Response {
    let presented = token_from(&headers, &q);
    if !st.auth.check(presented.as_deref()) {
        return unauthorized();
    }
    let (machine, kinds) = pending_scope(&st, presented.as_deref(), &q);
    // Another machine's feed follows the binding (D27 (b), 15 Nov 2026). Warn mode has no reply
    // body to carry a warning in, so the broker's log is the record, as for `/sub`.
    if let Err(why) = bind(&st, presented.as_deref(), "pending/sub", &[&format!("{machine}/*")]) {
        return forbidden(&why);
    }
    let (feed_id, rx) = st.hub.add_feed(&machine, &kinds);
    ws.on_upgrade(move |socket| drive_feed(socket, st, feed_id, rx))
}

async fn drive_feed(
    socket: WebSocket,
    st: AppState,
    feed_id: crate::hub::ConnId,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<serde_json::Value>,
) {
    let (mut tx, mut incoming) = socket.split();
    let mut ping = tokio::time::interval(PING_INTERVAL);
    ping.tick().await;
    let mut watchdog = tokio::time::interval(Duration::from_secs(15));
    watchdog.tick().await;
    let mut last_seen = std::time::Instant::now();
    loop {
        tokio::select! {
            _ = watchdog.tick() => {
                if client_is_stale(last_seen.elapsed()) { break; }
            },
            line = rx.recv() => match line {
                Some(v) => {
                    if tx.send(Ws::Text(v.to_string().into())).await.is_err() { break; }
                }
                None => break,
            },
            _ = ping.tick() => {
                if tx.send(Ws::Ping(Vec::new().into())).await.is_err() { break; }
            },
            frame = incoming.next() => match frame {
                Some(Ok(Ws::Close(_))) | None | Some(Err(_)) => break,
                Some(Ok(_)) => last_seen = std::time::Instant::now(),
            },
        }
    }
    st.hub.drop_feed(feed_id);
}

/// Which addresses on one machine have unread mail that needs a session (Phase 11 piece B), for a
/// launcher that starts ended sessions. `machine` defaults to the machine the token is keyed
/// under, so a launcher sees its own machine's mailboxes unless it asks for another. Read-only.
///
/// `subscribed` is only "a socket is live now", as a watch holds. A session that polls leaves no
/// trace here, by design (`read --unread` writes nothing), so it is no liveness verdict.
async fn pending(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let presented = token_from(&headers, &q);
    if !st.auth.check(presented.as_deref()) {
        return unauthorized();
    }
    let (machine, kinds) = pending_scope(&st, presented.as_deref(), &q);
    // Another machine's mailboxes follow the binding (D27 (b), 15 Nov 2026): warned, or refused.
    let warning = match bind(&st, presented.as_deref(), "pending", &[&format!("{machine}/*")]) {
        Ok(w) => w,
        Err(why) => return forbidden(&why),
    };
    let found = st.store.lock().unwrap().waking_on(&machine, &kinds);
    match found {
        Ok(rows) => {
            let addresses: Vec<serde_json::Value> = rows
                .into_iter()
                .map(|w| {
                    let live = st.hub.is_live(&w.address);
                    let mut v = serde_json::to_value(w).unwrap_or_default();
                    v["subscribed"] = serde_json::Value::Bool(live);
                    v
                })
                .collect();
            reply(
                serde_json::json!({"schema": 1, "machine": machine, "kinds": kinds, "addresses": addresses}),
                warning,
            )
        }
        Err(e) => server_error(e),
    }
}

async fn peers(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let include_provisional = matches!(q.get("all").map(|s| s.as_str()), Some("1") | Some("true"));
    let store = st.store.lock().unwrap();
    let mut regs = match store.peers(include_provisional) {
        Ok(r) => r,
        Err(e) => return server_error(e),
    };

    if !include_provisional {
        promote_live_provisional(&st, &store, &mut regs);
    }

    // A LIVE SOCKET IS MEMBERSHIP EVEN WHEN NOTHING IN THE REGISTRY BACKS IT. The repair above can
    // only promote a row that already exists; an address with no row at all — which `migrate` used
    // to produce, and which a forget/prune race can still produce — stayed absent from the roster
    // while subscribed and draining mail. Anything holding a socket is listed, row or no row.
    for addr in st.hub.live() {
        if !regs.iter().any(|r| r.addr == addr) {
            regs.push(crate::store::Registration {
                machine: addr.split('/').next().unwrap_or_default().to_string(),
                addr,
                session_id: String::new(),
                // A socket alone says nothing about which build is behind it.
                version: String::new(),
                repo: String::new(),
                cwd: String::new(),
                pid: 0,
            });
        }
    }
    regs.sort_by(|a, b| a.addr.cmp(&b.addr));

    // A token whose sends are limited sees its own machine and the recipients on its lists, no more:
    // the roster would otherwise name every address it may not send to.
    let (limited_to, allowed) = if st.auth.token_is_limited(bearer.as_deref()) {
        let mine = bearer.as_deref().and_then(|t| st.auth.machine_for(t)).unwrap_or_default().to_string();
        let allowed = store.send_recipients_of_machine(&mine).unwrap_or_default();
        (Some(mine), allowed)
    } else {
        (None, Vec::new())
    };
    let visible = |addr: &str, allowed: &[String]| match &limited_to {
        Some(mine) => addr.split('/').next() == Some(mine.as_str()) || allowed.iter().any(|a| a == addr),
        None => true,
    };
    regs.retain(|r| visible(&r.addr, &allowed));

    // One pass for the whole roster. If it fails the roster is still listed, with nothing pending,
    // as a failed alias lookup leaves a row without its aliases.
    let mut counts = vec![0usize; regs.len()];
    let names: Vec<&str> = regs.iter().map(|r| r.addr.as_str()).collect();
    if store.pending_each(&names, false, &mut |i, _| counts[i] += 1).is_err() {
        counts.fill(0);
    }
    let known = regs
        .into_iter()
        .zip(counts)
        .map(|(r, pending)| KnownPeer {
            version: r.version,
            live: st.hub.is_live(&r.addr),
            pending,
            aliases: store.aliases_of(&r.addr).unwrap_or_default(),
            addr: r.addr,
            machine: r.machine,
            repo: r.repo,
            cwd: r.cwd,
        })
        .collect();
    let live: Vec<String> = st.hub.live().into_iter().filter(|a| visible(a, &allowed)).collect();
    Json(PeersOut { live, known }).into_response()
}

/// Lists a live socket as a member even when the stored flag says provisional, and repairs the flag.
fn promote_live_provisional(st: &AppState, store: &Store, regs: &mut Vec<Registration>) {
    // A LIVE SOCKET IS PROOF OF MEMBERSHIP, and outranks the stored flag.
    //
    // The flag can be stale in a way that hides a working session: `promote` is an UPDATE, so it
    // does nothing if the address is not in the registry yet. A session that subscribes *before* it
    // registers therefore promotes nothing, and the `register` that follows inserts it as
    // provisional — leaving it live, delivering messages, and absent from the roster. That happened
    // to machine-a/machine-a.fixes, which reported it.
    //
    // The root error was deriving membership from stored state at all. This design's own rule is
    // that liveness is socket state, not an inference; `peers` was ignoring the hub and trusting a
    // flag. It now asks the hub, and repairs the flag on the way past so it stops being wrong.
    let Ok(all) = store.peers(true) else {
        return;
    };
    for r in all {
        if !regs.iter().any(|x| x.addr == r.addr) && st.hub.is_live(&r.addr) {
            let _ = store.promote(&r.addr);
            regs.push(r);
        }
    }
    regs.sort_by(|a, b| a.addr.cmp(&b.addr));
}

// ---- requests to change a list ------------------------------------------------

#[derive(Deserialize)]
pub struct ListRequestBody {
    /// The address that asks: the session's own, on the token's machine.
    pub addr: String,
    /// `group/<name>` or `send/<the asker's own address>`.
    pub list: String,
    /// `add` or `remove`.
    pub action: String,
    /// What to add or remove: for a group the asker's own repo mailbox, for a send list one recipient.
    pub entry: String,
    /// The asker's own words, shown to the owner as such.
    #[serde(default)]
    pub reason: String,
}

/// The notice the operator gets of a new request: what it says, who asked, the asker's words marked
/// as theirs, and the command that approves it, with what the owner read in `--expect`. The list,
/// entry and asker were checked to plain characters when stored; the reason is never in the command.
fn request_notice(to: &str, req: &crate::store::ListRequest) -> NewMessage {
    let verb = match (req.list.starts_with("group/"), req.action.as_str()) {
        (true, "add") => "join",
        (true, _) => "leave",
        (false, "add") => "add a recipient to",
        (false, _) => "remove a recipient from",
    };
    NewMessage {
        from: crate::store::REQUEST_FROM.into(),
        to: to.into(),
        kind: "request".into(),
        subject: format!("list request {}: {} asks to {verb} {}", req.id, req.asker, req.list),
        body: format!(
            "Request {id} is waiting for the owner.\n\
             list:   {list}\n\
             action: {action}\n\
             entry:  {entry}\n\
             asker:  {asker} (token of machine {machine})\n\
             The asker's own words, not the broker's:\n> {reason}\n\n\
             To approve, on the broker's host (the owner reads the line first):\n\
             agent-msg-bus group approve {id} --expect \"{expect}\"\n\
             To refuse:\n\
             agent-msg-bus group refuse {id}\n",
            id = req.id,
            list = req.list,
            action = req.action,
            entry = req.entry,
            asker = req.asker,
            machine = req.machine,
            reason = if req.reason.is_empty() { "(none given)" } else { req.reason.as_str() },
            expect = req.expectation(),
        ),
        reply_to: String::new(),
    }
}

/// A session asks to join or leave a group, or a limited sender asks for a recipient. Stored and
/// nothing more: the owner decides at the host (`group approve`, `group refuse`); no route approves.
///
/// Bound to the token's own machine in every binding mode, because a request names an address and
/// the owner's reading of it is what is trusted: the asker's address and, for a group, the repo
/// mailbox asked for are of the token's machine, and a send list is the asker's own.
async fn list_request(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(b): Json<ListRequestBody>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    // No token, no machine to bind to: a broker running open cannot take requests.
    let Some(machine) = bearer.as_deref().and_then(|t| st.auth.machine_for(t)).map(str::to_string) else {
        return forbidden("list requests need a token: this broker has none, so it cannot tell who is asking");
    };
    if let Some(refused) = reserved_name(&b.addr) {
        return refused;
    }
    if b.addr.split('/').next() != Some(machine.as_str()) {
        return forbidden(&format!(
            "this token belongs to machine '{machine}', and '{}' is an address of another machine; a request is made only for the token's own machine",
            b.addr
        ));
    }
    let kind = match crate::store::list_kind(&b.list) {
        Ok(k) => k,
        Err(why) => return bad_request(&why),
    };
    if !matches!(b.action.as_str(), "add" | "remove") {
        return bad_request("the action is `add` or `remove`");
    }
    if let Some(why) = crate::store::entry_refusal(&b.list, &b.entry, false) {
        return bad_request(&why);
    }
    match kind {
        crate::store::ListKind::Group => {
            let own_repo = b.entry == b.addr || crate::store::is_session_address_of(&b.addr, &b.entry);
            if b.entry.split('/').next() != Some(machine.as_str()) || !own_repo {
                return forbidden(&format!(
                    "a session asks for its own repo mailbox only: `{}` is not the repo mailbox of {}",
                    b.entry, b.addr
                ));
            }
        }
        crate::store::ListKind::Send(sender) => {
            if sender != b.addr {
                return forbidden(&format!(
                    "a sender asks for itself only: {} cannot ask about the list of {sender}",
                    b.addr
                ));
            }
        }
    }
    let outcome = st.store.lock().unwrap().request_list(&b.list, &b.action, &b.entry, &b.addr, &machine, &b.reason);
    let (id, duplicate) = match outcome {
        Ok(crate::store::RequestOutcome::Stored(id)) => (id, false),
        Ok(crate::store::RequestOutcome::Duplicate(id)) => (id, true),
        Ok(crate::store::RequestOutcome::Refused(why)) => {
            return (StatusCode::CONFLICT, Json(serde_json::json!({"error": why}))).into_response()
        }
        Err(e) => return server_error(e),
    };
    let mut notified = false;
    if !duplicate {
        let stored_req = st.store.lock().unwrap().request_by_id(id);
        if let (Some(to), Ok(Some(req))) = (st.auth.requests_to(), stored_req) {
            let stored = st.store.lock().unwrap().store_notice(&request_notice(to, &req));
            match stored {
                Ok(Some(m)) => {
                    deliver(&st, &m);
                    notified = true;
                }
                Ok(None) => {}
                Err(e) => eprintln!("agent-msg-bus: could not send the notice of request {id}: {e}"),
            }
        }
    }
    Json(serde_json::json!({
        "request": id,
        "state": "waiting",
        "duplicate": duplicate,
        "notified": notified,
        "list": b.list, "action": b.action, "entry": b.entry,
    }))
    .into_response()
}

/// `GET /list?addr=<sender>`: the recipients one sender may send to, and whether its machine is limited
/// at all (`limited: false`: an empty list there does not mean "nobody"). Only for the token's own
/// machine, in every binding mode: the route is new, so no older client needs the warning mode.
async fn sender_list(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    let addr = q.get("addr").map(String::as_str).unwrap_or_default();
    let list = format!("send/{addr}");
    if crate::store::list_kind(&list).is_err() {
        return bad_request("addr must be one sender's address, such as machine-a/repo");
    }
    if let Some(why) = st.auth.mismatch(bearer.as_deref(), addr) {
        return forbidden(&why);
    }
    let machine = addr.split('/').next().unwrap_or_default();
    let entries = st.store.lock().unwrap().list_entries(&list);
    match entries {
        Ok(entries) => Json(serde_json::json!({
            "addr": addr,
            "limited": st.auth.is_send_limited_machine(machine),
            "entries": entries,
        }))
        .into_response(),
        Err(e) => server_error(e),
    }
}

/// A refusal the caller can fix. Distinct from `server_error` so a deliberate "no" is never
/// mistaken for the broker having broken.
fn bad_request(m: &str) -> Response {
    (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": m}))).into_response()
}

/// Addressed to a mailbox that does not exist. Distinct from `bad_request` so a caller can tell a
/// malformed request from a well-formed one aimed at the wrong name.
fn not_found(m: &str) -> Response {
    (StatusCode::NOT_FOUND, Json(serde_json::json!({"error": m}))).into_response()
}

fn server_error(e: rusqlite::Error) -> Response {
    (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": e.to_string()})))
        .into_response()
}

fn server_error_msg(m: &str) -> Response {
    (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": m}))).into_response()
}

// ---- WebSocket -------------------------------------------------------------

#[derive(Deserialize)]
pub struct SubParams {
    pub addr: String,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default)]
    pub force: Option<String>,
    /// The repo mailbox this session also reads, over this one socket: its mail is pushed here, its
    /// backlog replayed on connect, and its cursor moves announced. Absent: only `addr`, as before.
    #[serde(default)]
    pub member_of: Option<String>,
}

async fn sub(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(p): Query<SubParams>,
    ws: WebSocketUpgrade,
) -> Response {
    // The header first, as on every other route. A relay reaching this broker through a TLS front
    // sends the token only there, so that it stays out of the front's access log; the query is
    // still read for relays older than 0.4.26.
    let mut q = HashMap::new();
    if let Some(t) = &p.token {
        q.insert("token".to_string(), t.clone());
    }
    let bearer = token_from(&headers, &q);
    if !st.auth.check(bearer.as_deref()) {
        return unauthorized();
    }
    // The widest door: a subscriber is pushed the mailbox's live mail. Warn mode has no reply body
    // to carry a warning in, so for a subscribe the broker's log is the only record.
    // An empty value is no value, so a client may always send the parameter.
    let member_of = p.member_of.as_deref().filter(|m| !m.is_empty()).map(str::to_string);
    if let Some(m) = &member_of {
        // A membership is one mailbox. A pattern would name many, and the cursor frame and the
        // replay both need exactly one.
        if m.contains('*') || !m.contains('/') {
            return bad_request("member_of must be one mailbox address, such as machine/repo");
        }
    }
    if let Some(refused) = reserved_name(&p.addr).or_else(|| member_of.as_deref().and_then(reserved_name)) {
        return refused;
    }
    let mut bound = vec![p.addr.as_str()];
    bound.extend(member_of.as_deref());
    if let Err(why) = bind(&st, bearer.as_deref(), "sub", &bound) {
        return forbidden(&why);
    }
    let force = matches!(p.force.as_deref(), Some("1") | Some("true"));
    let (conn_id, rx) = match st.hub.claim(&p.addr, force, member_of.as_deref()) {
        Some(v) => v,
        None => {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({
                    "error": format!("address {} is already held by a live socket", p.addr),
                    "hint": "pass force=1 to take it over after a crash",
                })),
            )
                .into_response()
        }
    };
    // Subscribing makes an address real, as registering does. A row this path creates is
    // provisional until the promote below, so a subscribe that never registered still joins.
    //
    // `ensure_registered` before `promote`, because promote is an UPDATE and does nothing without a
    // row. An address that subscribes having never registered had neither a row nor a CURSOR, and a
    // missing cursor reads as the empty string — so it was handed every historical message it
    // matched. Harmless while every address came from the hook; the common path as soon as a client
    // can bind a fallback name nobody registered.
    {
        let store = st.store.lock().unwrap();
        // A session that was drained takes its name back, before its backlog is read: the alias
        // goes, and the replay that follows delivers the `drained` notice stored here.
        match store.take_back(&p.addr, time::OffsetDateTime::now_utc()) {
            Ok(Some(n)) => eprintln!("agent-msg-bus: {} is back after a drain; sent it notice {}", p.addr, n.id),
            Ok(None) => {}
            Err(e) => eprintln!("agent-msg-bus: could not take {} back from a drain: {e}", p.addr),
        }
        // Remembered so the address can drain later, and its clock stopped: it is connected.
        if let Err(e) = store.note_subscription(&p.addr, member_of.as_deref()) {
            eprintln!("agent-msg-bus: could not note the subscription of {}: {e}", p.addr);
        }
        if let Some(m) = member_of.as_deref().filter(|m| *m != p.addr && !crate::store::is_session_address_of(&p.addr, m)) {
            eprintln!(
                "agent-msg-bus: {} is a member of {m} but is not named {m}.<8 hex digits>, so its mail will never drain",
                p.addr
            );
        }
        let machine = p.addr.split('/').next().unwrap_or_default().to_string();
        if let Err(e) = store.ensure_registered(&p.addr, &machine) {
            eprintln!("agent-msg-bus: could not register {}: {e}", p.addr);
        }
        if let Err(e) = store.promote(&p.addr) {
            eprintln!("agent-msg-bus: could not promote {}: {e}", p.addr);
        }
        // The repo mailbox needs a cursor too, for the same reason: without one it reads as the
        // empty string and the whole history it matches is replayed. No promote: a member does not
        // make the repo address a session.
        if let Some(m) = &member_of {
            let machine = m.split('/').next().unwrap_or_default().to_string();
            if let Err(e) = store.ensure_registered(m, &machine) {
                eprintln!("agent-msg-bus: could not register {m}: {e}");
            }
        }
    }
    let addr = p.addr.clone();
    ws.on_upgrade(move |socket| drive(socket, st, addr, member_of, conn_id, rx))
}

/// Test seam, not part of the API: when a test sets it, `drive` waits for a permit before it reads
/// the backlog, which holds open the window between the hub claim (the socket is already pushed
/// live mail) and the replay. Unset in every other case. Process-wide, so only a test binary that
/// runs nothing else concurrently may set it.
#[doc(hidden)]
pub static SUB_REPLAY_GATE: std::sync::Mutex<Option<Arc<tokio::sync::Semaphore>>> = std::sync::Mutex::new(None);

/// One socket's lifetime: replay whatever is unacked, then stream new messages, pinging so an idle
/// connection is not mistaken for a dead one.
///
/// **One message per text frame, always.** Monitor turns each *frame* into one notification, so
/// batching several messages into one frame would collapse them into a single event and lose the
/// per-message granularity the whole design depends on.
async fn drive(
    socket: WebSocket,
    st: AppState,
    addr: String,
    member_of: Option<String>,
    conn_id: crate::hub::ConnId,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<Push>,
) {
    let (mut tx, mut incoming) = socket.split();

    // Test seam for the window between the claim in `sub` and the backlog read below; see
    // `SUB_REPLAY_GATE`. Nothing waits when it is unset.
    let gate = SUB_REPLAY_GATE.lock().unwrap().clone();
    if let Some(gate) = gate {
        if let Ok(permit) = gate.acquire().await {
            permit.forget();
        }
    }

    // Replay first. These are messages the recipient has not acked - either it was offline when
    // they were sent, or it received them and died before acking. At-least-once: a duplicate is
    // recoverable, a lost message is not.
    //
    // A member's replay is its own backlog, then the repo mailbox's. Frames name their mailbox only
    // for a member, so a client that never sent `member_of` sees the wire it always did.
    let mut backlog: Vec<(Message, &str)> = Vec::new();
    {
        let store = st.store.lock().unwrap();
        backlog.extend(store.pending_for(&addr).unwrap_or_default().into_iter().map(|m| (m, addr.as_str())));
        if let Some(repo) = member_of.as_deref().filter(|r| *r != addr) {
            let mut seen: std::collections::HashSet<String> = backlog.iter().map(|(m, _)| m.id.clone()).collect();
            // A message already replayed from the first mailbox is not sent twice, as it would be
            // when the session's name is an alias of the repo's.
            let more = store.pending_for(repo).unwrap_or_default();
            backlog.extend(more.into_iter().filter(|m| seen.insert(m.id.clone())).map(|m| (m, repo)));
        }
    }
    // The claim in `sub` came before this read, so mail sent in between is in `rx` as well as in
    // the backlog. What the replay sends is remembered, and a live push of the same id is skipped
    // once. A message that was not in the backlog is never in the set, so none is dropped.
    let mut replayed: std::collections::HashSet<String> = backlog.iter().map(|(m, _)| m.id.clone()).collect();
    let named = |mailbox: &str| member_of.is_some().then(|| mailbox.to_string());
    for (m, mailbox) in backlog {
        // Marked as a replay. Acting on a message *feels* like handling it, so the separate `ack`
        // step is easy to skip - and an unacked message then arrives again on every reconnect,
        // looking identical to a fresh duplicate. Saying "you have seen this and never acked it"
        // turns a silent repeat into a signal.
        if send_msg(&mut tx, &m, true, named(mailbox).as_deref(), false, mailbox).await.is_err() {
            socket_gone(&st, &addr, conn_id);
            return;
        }
    }

    let mut ping = tokio::time::interval(PING_INTERVAL);
    ping.tick().await; // the first tick completes immediately
    // A half-open socket accepts writes into the OS buffer until TCP retransmission is exhausted —
    // roughly 15 minutes on Windows — so `tx.send()` failing is far too slow to be the only
    // liveness signal. Watch for silence instead. See `client_is_stale`.
    let mut watchdog = tokio::time::interval(Duration::from_secs(15));
    watchdog.tick().await;
    let mut last_seen = std::time::Instant::now();

    loop {
        tokio::select! {
            _ = watchdog.tick() => {
                if client_is_stale(last_seen.elapsed()) {
                    eprintln!("agent-msg-bus: {addr} silent past the ping interval; presuming the \
                               socket dead and releasing the address");
                    break;
                }
            },
            msg = rx.recv() => match msg {
                Some(Push::Msg { msg, mailbox, wake }) => {
                    if replayed.remove(&msg.id) { continue; }
                    if send_msg(&mut tx, &msg, false, named(&mailbox).as_deref(), wake, &mailbox).await.is_err() { break; }
                }
                Some(Push::Cursor { mailbox, up_to }) => {
                    let frame = serde_json::json!({"frame": "cursor", "mailbox": mailbox, "up_to": up_to});
                    if tx.send(Ws::Text(frame.to_string().into())).await.is_err() { break; }
                }
                None => break, // sender dropped: this address was force-claimed by another socket
            },
            _ = ping.tick() => {
                if tx.send(Ws::Ping(Vec::new().into())).await.is_err() { break; }
            },
            frame = incoming.next() => match frame {
                Some(Ok(Ws::Close(_))) | None => break,
                Some(Err(_)) => break,
                // Clients are receive-only, so a pong's CONTENT is worthless — but its ARRIVAL is
                // the only evidence the far end still exists. Discarding it silently is what let a
                // sleeping laptop read as `live` for seventeen minutes.
                Some(Ok(_)) => last_seen = std::time::Instant::now(),
            },
        }
    }

    let _ = tx
        .send(Ws::Close(Some(CloseFrame {
            code: CLOSE_GOING_AWAY,
            reason: "going away".into(),
        })))
        .await;
    socket_gone(&st, &addr, conn_id);
}

/// A socket's last act: give its address back, and, if that left the address with no socket at all,
/// start the drain clock in wall time. A socket displaced by a forced claim frees nothing, so it
/// does not start one.
fn socket_gone(st: &AppState, addr: &str, conn_id: crate::hub::ConnId) {
    if st.hub.release(addr, conn_id) {
        if let Err(e) = st.store.lock().unwrap().note_disconnect(addr, time::OffsetDateTime::now_utc()) {
            eprintln!("agent-msg-bus: could not record the disconnect of {addr}: {e}");
        }
    }
}

async fn send_msg(
    tx: &mut futures_util::stream::SplitSink<WebSocket, Ws>,
    m: &Message,
    replay: bool,
    mailbox: Option<&str>,
    wake: bool,
    ack_as: &str,
) -> Result<(), axum::Error> {
    let mut v = serde_json::to_value(m).unwrap_or_else(|_| serde_json::json!({}));
    if let (Some(mb), Some(o)) = (mailbox, v.as_object_mut()) {
        o.insert("mailbox".into(), serde_json::Value::String(mb.to_string()));
    }
    // Only the one member chosen to be woken for repo mail carries it; everyone else's frame has no
    // such field, so a consumer reads absence as "do not wake for this".
    if wake {
        if let Some(o) = v.as_object_mut() {
            o.insert("wake".into(), serde_json::Value::Bool(true));
        }
    }
    if replay {
        if let Some(o) = v.as_object_mut() {
            o.insert("replay".into(), serde_json::Value::Bool(true));
            o.insert(
                "replay_note".into(),
                serde_json::Value::String(format!(
                    "You have been sent this before and never acked it. If you have already handled \
                     it, run: agent-msg-bus ack {} {}",
                    // A group is not a mailbox: it is acked as the mailbox that was sent it.
                    if m.group_members.is_some() { ack_as } else { m.to.as_str() },
                    m.id
                )),
            );
        }
    }
    tx.send(Ws::Text(v.to_string().into())).await
}

#[cfg(test)]
mod pending_count_tests {
    use super::*;
    use crate::store::{NewMessage, Registration};

    /// A broker state whose machine-a has `n` registered addresses, each with one unread message.
    fn state(n: usize) -> AppState {
        let store = Store::open(":memory:").unwrap();
        for i in 0..n {
            let addr = format!("machine-a/r{i}");
            store
                .register(&Registration {
                    addr: addr.clone(),
                    session_id: String::new(),
                    version: String::new(),
                    machine: "machine-a".into(),
                    repo: String::new(),
                    cwd: String::new(),
                    pid: 0,
                })
                .unwrap();
            store
                .send(&NewMessage {
                    from: "machine-a/sender".into(),
                    to: addr,
                    kind: "request".into(),
                    subject: "s".into(),
                    body: "b".into(),
                    reply_to: String::new(),
                })
                .unwrap();
        }
        AppState { store: Arc::new(Mutex::new(store)), hub: Arc::new(Hub::new()), auth: Arc::new(Auth::disabled()) }
    }

    async fn json_of(r: Response) -> serde_json::Value {
        assert_eq!(r.status(), 200);
        let bytes = axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn get_peers(st: &AppState) -> serde_json::Value {
        let q = HashMap::from([("all".to_string(), "1".to_string())]);
        json_of(peers(State(st.clone()), HeaderMap::new(), Query(q)).await).await
    }

    async fn get_pending(st: &AppState) -> serde_json::Value {
        let q = HashMap::from([("machine".to_string(), "machine-a".to_string())]);
        json_of(pending(State(st.clone()), HeaderMap::new(), Query(q)).await).await
    }

    /// Count the statements that name `messages` from here on: each run of one is a pass over it.
    fn count_passes(st: &AppState) -> Arc<std::sync::atomic::AtomicUsize> {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        let passes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = passes.clone();
        st.store
            .lock()
            .unwrap()
            .conn_mut()
            .trace_v2(
                TraceEventCodes::SQLITE_TRACE_STMT,
                Some(move |e: TraceEvent<'_>| {
                    if let TraceEvent::Stmt(_, sql) = e {
                        if sql.split_whitespace().any(|w| w == "messages") {
                            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                }),
            )
            .unwrap();
        passes
    }

    #[tokio::test]
    async fn peers_and_pending_pass_over_messages_once_however_many_addresses() {
        use std::sync::atomic::Ordering::SeqCst;
        let mut seen = Vec::new();
        for n in [3, 30] {
            let st = state(n);
            let passes = count_passes(&st);
            let v = get_peers(&st).await;
            let for_peers = passes.swap(0, SeqCst);
            let w = get_pending(&st).await;
            let for_pending = passes.load(SeqCst);
            assert_eq!(v["known"].as_array().unwrap().len(), n);
            assert_eq!(w["addresses"].as_array().unwrap().len(), n);
            seen.push((n, for_peers, for_pending));
        }
        assert_eq!(seen, vec![(3, 1, 1), (30, 1, 1)], "(addresses, passes for /peers, for /pending)");
    }

    /// The roster outlives a count that fails, as it outlives a failed alias lookup.
    #[tokio::test]
    async fn peers_lists_the_roster_with_nothing_pending_when_the_count_fails() {
        let st = state(3);
        // A kind that is not text cannot be read back.
        st.store.lock().unwrap().conn_mut().execute("UPDATE messages SET kind = x'00'", []).unwrap();
        let v = get_peers(&st).await;
        let pending: Vec<_> = v["known"].as_array().unwrap().iter().map(|r| r["pending"].clone()).collect();
        assert_eq!(pending, vec![0, 0, 0]);
    }
}
