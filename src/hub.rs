//! Live connection registry and token auth.
//!
//! **Liveness is socket state.** An address is live if and only if it currently holds a WebSocket
//! here. The old bus inferred liveness from PID existence, which reported dead sessions as live;
//! on a box carrying ~25 stale agent processes that was a false positive waiting to happen. There
//! is nothing to infer here: the socket is in the map or it is not.

use crate::store::{addr_matches, Message};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use tokio::sync::mpsc;

/// Identifies one socket's occupancy of an address, so a departing connection can only ever release
/// *its own* claim.
///
/// The first version guarded release with `tx.is_closed()`, which is never true at the point a
/// connection tears down — its own receiver is still alive — so addresses were never released and a
/// session could not reconnect without `force=1`. An epoch makes the ownership question exact
/// instead of inferred.
pub type ConnId = u64;

pub struct Hub {
    conns: Mutex<HashMap<String, (ConnId, mpsc::UnboundedSender<Message>)>>,
    /// Waking-mail feeds (`/pending/sub`), by connection. Kept apart from `conns` on purpose: a feed
    /// holds no address, so it never makes one live and never takes a mailbox's mail.
    feeds: Mutex<HashMap<ConnId, Feed>>,
    next_id: AtomicU64,
}

/// One feed: the machine it watches, the kinds it wants (lower case), and where its lines go.
struct Feed {
    machine: String,
    kinds: Vec<String>,
    tx: mpsc::UnboundedSender<serde_json::Value>,
}

impl Default for Hub {
    fn default() -> Self {
        Self::new()
    }
}

impl Hub {
    pub fn new() -> Hub {
        Hub {
            conns: Mutex::new(HashMap::new()),
            feeds: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
    }

    /// Start a feed of `machine`'s waking mail of `kinds`. The receiver gets one metadata line per
    /// message and address; nothing is replayed.
    pub fn add_feed(&self, machine: &str, kinds: &[String]) -> (ConnId, mpsc::UnboundedReceiver<serde_json::Value>) {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = mpsc::unbounded_channel();
        let kinds = kinds.iter().map(|k| k.to_lowercase()).collect();
        self.feeds.lock().unwrap().insert(id, Feed { machine: machine.to_string(), kinds, tx });
        (id, rx)
    }

    pub fn drop_feed(&self, id: ConnId) {
        self.feeds.lock().unwrap().remove(&id);
    }

    /// Whether any feed is held, so a send can skip working out who it reached when nobody asks.
    pub fn has_feeds(&self) -> bool {
        !self.feeds.lock().unwrap().is_empty()
    }

    /// Tell each feed watching an address's machine that `msg` reached it. `reached` is every
    /// registered address the message matched, with its machine. The sender is never told of its
    /// own message, as `deliver_to` never pushes it one. Metadata only: no subject, no body.
    pub fn notify_feeds(&self, msg: &Message, reached: &[(String, String)]) {
        let feeds = self.feeds.lock().unwrap();
        let kind = msg.kind.to_lowercase();
        for feed in feeds.values() {
            if !feed.kinds.contains(&kind) {
                continue;
            }
            for (addr, machine) in reached {
                if machine != &feed.machine || (addr == &msg.from && !msg.is_reminder()) {
                    continue;
                }
                let _ = feed.tx.send(serde_json::json!({
                    "address": addr, "id": msg.id, "kind": msg.kind, "ts": msg.ts,
                }));
            }
        }
    }

    /// Claim `addr` for a new socket.
    ///
    /// Returns `None` if the address is already held by a live socket and `force` is not set. Two
    /// sockets on one address would each consume part of the other's mail - the same class of bug
    /// as the old machine-wide whoami file, where the second session to start silently took over
    /// the first one's identity and read its messages.
    pub fn claim(
        &self,
        addr: &str,
        force: bool,
    ) -> Option<(ConnId, mpsc::UnboundedReceiver<Message>)> {
        let mut conns = self.conns.lock().unwrap();
        if conns.contains_key(addr) && !force {
            return None;
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = mpsc::unbounded_channel();
        // A forced claim overwrites the old sender, which closes the previous socket's receiver and
        // ends that connection.
        conns.insert(addr.to_string(), (id, tx));
        Some((id, rx))
    }

    /// Release `addr`, but only if this connection is still the occupant. A socket that was
    /// force-displaced must not evict its replacement on the way out.
    pub fn release(&self, addr: &str, id: ConnId) {
        let mut conns = self.conns.lock().unwrap();
        if conns.get(addr).map(|(held, _)| *held == id).unwrap_or(false) {
            conns.remove(addr);
        }
    }

    pub fn live(&self) -> Vec<String> {
        let mut v: Vec<String> = self.conns.lock().unwrap().keys().cloned().collect();
        v.sort();
        v
    }

    pub fn is_live(&self, addr: &str) -> bool {
        self.conns.lock().unwrap().contains_key(addr)
    }

    /// Push a message to a caller-chosen set of live addresses, except the sender.
    ///
    /// The set is decided by the caller rather than here, because deciding it needs the store: a
    /// socket holds ONE address, but a mailbox can answer to several, so after a migration the
    /// successor holds the new name while the message is addressed to a name it inherited. Matching
    /// `msg.to` against the socket's own address - which is what this did - meant a live successor
    /// was never pushed to at all. The message still arrived, on that session's next reconnect
    /// replay, which is why the symptom looked like a merely cosmetic status line on the sending
    /// side; what had actually happened is that push delivery quietly degraded into polling for
    /// every migrated address, and waking an idle session is the whole point of this bus.
    ///
    /// Resolving in the caller also keeps the store lock from ever being taken while the hub lock
    /// is held, which is the opposite of the order every other path uses.
    ///
    /// Best-effort by design: anything not delivered here is still in the store and replays on the
    /// recipient's next connect. Delivery is never assumed from a successful push - only from an
    /// explicit ack.
    pub fn deliver_to(&self, msg: &Message, targets: &[String]) -> usize {
        let conns = self.conns.lock().unwrap();
        let mut sent = 0;
        for addr in targets {
            // A sender is never pushed its own message, except a reminder it set for itself.
            if addr == &msg.from && !msg.is_reminder() {
                continue;
            }
            if let Some((_, tx)) = conns.get(addr) {
                if tx.send(msg.clone()).is_ok() {
                    sent += 1;
                }
            }
        }
        sent
    }

    /// Live addresses this message would reach if aliases did not exist.
    ///
    /// Kept for callers with no store to consult - the relay's own fan-out - and used by
    /// `deliver_to`'s callers only as a starting set.
    pub fn matching(&self, pattern: &str) -> Vec<String> {
        let conns = self.conns.lock().unwrap();
        conns.keys().filter(|a| addr_matches(pattern, a)).cloned().collect()
    }
}

/// Token -> machine label.
///
/// The token travels in the query string because Monitor's `ws` schema is `{url, protocols}` with
/// no headers field - verified against a real handshake, not assumed. That is acceptable for a
/// LAN-only service and is the specific reason this must not be exposed over WAN unrevisited.
pub struct Auth {
    tokens: HashMap<String, String>,
    disabled: bool,
    binding: Binding,
    /// The addresses that sign, and the signatures seen lately. Empty unless `serve --keys`.
    signers: crate::sign::Signers,
}

/// What a broker does when a token acts for another machine's address.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Binding {
    /// Let it through, and say so: in the reply, as `binding_warning`, and in the broker's log.
    Warn,
    /// Refuse it with a 403 that names both machines.
    Enforce,
}

impl Auth {
    pub fn from_file(path: &str) -> std::io::Result<Auth> {
        let raw = std::fs::read_to_string(path)?;
        let map: HashMap<String, String> = serde_json::from_str(&raw)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        // file is machine -> token; index by token for lookup
        let tokens = map.into_iter().map(|(machine, token)| (token, machine)).collect();
        Ok(Auth { tokens, disabled: false, binding: Binding::Warn, signers: crate::sign::Signers::none() })
    }

    pub fn with_binding(self, binding: Binding) -> Auth {
        Auth { binding, ..self }
    }

    /// Name the addresses that must sign. Only ever set here, at start, from the operator's keys
    /// file: no route can add a key.
    pub fn with_signers(self, signers: crate::sign::Signers) -> Auth {
        Auth { signers, ..self }
    }

    pub fn signers(&self) -> &crate::sign::Signers {
        &self.signers
    }

    /// Only ever reached via an explicit `--insecure-no-auth` flag. There is deliberately no way to
    /// end up here by omission: a missing tokens file is a hard startup error, not a silent
    /// downgrade to open access.
    pub fn disabled() -> Auth {
        Auth { tokens: HashMap::new(), disabled: true, binding: Binding::Warn, signers: crate::sign::Signers::none() }
    }

    pub fn check(&self, token: Option<&str>) -> bool {
        if self.disabled {
            return true;
        }
        match token {
            Some(t) => self.tokens.contains_key(t),
            None => false,
        }
    }

    pub fn machine_for(&self, token: &str) -> Option<&str> {
        self.tokens.get(token).map(|s| s.as_str())
    }

    pub fn binding(&self) -> Binding {
        self.binding
    }

    /// Why this token may not act for `addr`, or `None` if it may.
    ///
    /// A token belongs to the machine `tokens.json` names it under, and an address to the machine
    /// before its `/`. Until this check, no route compared the two, so any machine's token could
    /// send under another session's name, ack its mailbox empty, or subscribe to its mail.
    ///
    /// With auth disabled there is no token and no machine, so nothing is bound.
    pub fn mismatch(&self, bearer: Option<&str>, addr: &str) -> Option<String> {
        if self.disabled {
            return None;
        }
        let mine = self.machine_for(bearer?)?;
        let theirs = addr.split_once('/').map_or(addr, |(m, _)| m);
        if mine == theirs {
            return None;
        }
        Some(format!(
            "this token belongs to machine '{mine}', and '{addr}' is an address of machine \
             '{theirs}'; a token acts only for its own machine's addresses"
        ))
    }
}

#[cfg(test)]
mod binding_tests {
    use super::*;

    fn auth() -> Auth {
        let tokens = [("tok-a".to_string(), "machine-a".to_string())].into_iter().collect();
        Auth { tokens, disabled: false, binding: Binding::Warn, signers: crate::sign::Signers::none() }
    }

    #[test]
    fn an_address_on_the_tokens_own_machine_is_allowed() {
        assert_eq!(auth().mismatch(Some("tok-a"), "machine-a/repo.role"), None);
    }

    /// A prefix match would let `machine-a` act for `machine-ab`.
    #[test]
    fn the_machine_is_compared_whole_not_as_a_prefix() {
        assert!(auth().mismatch(Some("tok-a"), "machine-ab/repo").is_some());
    }

    #[test]
    fn an_address_with_no_machine_part_is_a_mismatch() {
        assert!(auth().mismatch(Some("tok-a"), "machine-a").is_none());
        assert!(auth().mismatch(Some("tok-a"), "repo").is_some());
        assert!(auth().mismatch(Some("tok-a"), "*").is_some());
    }

    #[test]
    fn the_reason_names_both_machines() {
        let why = auth().mismatch(Some("tok-a"), "machine-b/x").unwrap();
        assert!(why.contains("machine-a") && why.contains("machine-b"), "{why}");
    }
}
