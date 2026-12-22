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
    conns: Mutex<HashMap<String, Conn>>,
    /// Waking-mail feeds (`/pending/sub`), by connection. Kept apart from `conns` on purpose: a feed
    /// holds no address, so it never makes one live and never takes a mailbox's mail.
    feeds: Mutex<HashMap<ConnId, Feed>>,
    next_id: AtomicU64,
}

/// What a socket is pushed: a message, or news that a shared mailbox's cursor moved.
#[derive(Clone, Debug)]
pub enum Push {
    /// A message, and the mailbox it was delivered from: the socket's own address, or the repo
    /// mailbox it is a member of. `wake` is set on exactly one member's copy of a repo mailbox's
    /// mail (D69 (c)): the one whose session should be woken for it. Never set on a socket's own
    /// mail, nor on a socket that is not a member.
    Msg { msg: Box<Message>, mailbox: String, wake: bool },
    /// An ack moved the cursor of `mailbox` to `up_to`, so a member can drop what it counted.
    Cursor { mailbox: String, up_to: String },
}

/// One live socket: who holds it, where its pushes go, and the repo mailbox it also reads, if any.
///
/// `member_of` is per connection and lives only as long as the socket does. Nothing is stored: a
/// session that reconnects says it again, and a broker restart forgets nothing it needs.
struct Conn {
    id: ConnId,
    tx: mpsc::UnboundedSender<Push>,
    member_of: Option<String>,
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
    /// registered address the message matched, with its machine. A sender is told of its own
    /// message only when it addressed itself, as in `deliver_to`. Metadata only: no subject, no body.
    pub fn notify_feeds(&self, msg: &Message, reached: &[(String, String)]) {
        let feeds = self.feeds.lock().unwrap();
        let kind = msg.kind.to_lowercase();
        for feed in feeds.values() {
            if !feed.kinds.contains(&kind) {
                continue;
            }
            for (addr, machine) in reached {
                if machine != &feed.machine || (addr == &msg.from && !msg.is_reminder() && !msg.is_to_self()) {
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
    ///
    /// `member_of` names a repo mailbox the socket also reads: it is then pushed that mailbox's mail
    /// and its cursor moves, over this one connection.
    pub fn claim(
        &self,
        addr: &str,
        force: bool,
        member_of: Option<&str>,
    ) -> Option<(ConnId, mpsc::UnboundedReceiver<Push>)> {
        let mut conns = self.conns.lock().unwrap();
        if conns.contains_key(addr) && !force {
            return None;
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = mpsc::unbounded_channel();
        // A forced claim overwrites the old sender, which closes the previous socket's receiver and
        // ends that connection.
        conns.insert(addr.to_string(), Conn { id, tx, member_of: member_of.map(str::to_string) });
        Some((id, rx))
    }

    /// Release `addr`, but only if this connection is still the occupant. A socket that was
    /// force-displaced must not evict its replacement on the way out.
    ///
    /// Returns whether it was: `true` means the address now has no socket, so a caller that keeps a
    /// disconnect time starts its clock; `false` means another socket holds it.
    pub fn release(&self, addr: &str, id: ConnId) -> bool {
        let mut conns = self.conns.lock().unwrap();
        if conns.get(addr).map(|c| c.id == id).unwrap_or(false) {
            conns.remove(addr);
            return true;
        }
        false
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
    ///
    /// **One member wakes (D69 (c)).** When the message reaches a repo mailbox, the sockets it is
    /// pushed to as a member (target mailbox is not the socket's own address) are the candidates,
    /// and exactly one of them is marked `wake`: the one that has been connected the longest, which
    /// is the lowest connection id, since ids are handed out in order of connecting. A session
    /// that has held its socket longest is the least likely to be a short-lived one about to go,
    /// and the choice is the same for every observer, so two brokers' worth of sessions never
    /// disagree about who was asked. A socket that is not a member never carries the mark.
    pub fn deliver_to(&self, msg: &Message, targets: &[(String, String)]) -> usize {
        let conns = self.conns.lock().unwrap();
        let mut sent = 0;
        let live = |addr: &String| addr != &msg.from || msg.is_reminder() || msg.is_to_self();
        let waker: Option<&String> = targets
            .iter()
            .filter(|(addr, mailbox)| addr != mailbox && live(addr))
            .filter_map(|(addr, _)| conns.get(addr).map(|c| (c.id, addr)))
            .min()
            .map(|(_, addr)| addr);
        for (addr, mailbox) in targets {
            // A sender is not pushed its own broadcast; it is pushed what it addressed to itself, and
            // its own reminders.
            if !live(addr) {
                continue;
            }
            if let Some(c) = conns.get(addr) {
                let wake = addr != mailbox && waker == Some(addr);
                let push = Push::Msg { msg: Box::new(msg.clone()), mailbox: mailbox.clone(), wake };
                if c.tx.send(push).is_ok() {
                    sent += 1;
                }
            }
        }
        sent
    }

    /// Every live socket with the repo mailbox it said it is a member of, or `None`. Sorted, so a
    /// caller's decisions do not depend on map order.
    pub fn live_members(&self) -> Vec<(String, Option<String>)> {
        let mut v: Vec<(String, Option<String>)> =
            self.conns.lock().unwrap().iter().map(|(a, c)| (a.clone(), c.member_of.clone())).collect();
        v.sort();
        v
    }

    /// Tell each of `addrs` that `mailbox`'s cursor moved to `up_to`. Sockets that are gone are
    /// skipped: a member that reconnects is replayed from the cursor and never needs the news.
    pub fn send_cursor(&self, addrs: &[String], mailbox: &str, up_to: &str) {
        let conns = self.conns.lock().unwrap();
        for addr in addrs {
            if let Some(c) = conns.get(addr) {
                let _ = c.tx.send(Push::Cursor { mailbox: mailbox.to_string(), up_to: up_to.to_string() });
            }
        }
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
    /// What to do when a token READS another machine's mail, for a machine not in `read_enforced`.
    read_binding: Binding,
    /// Machines whose tokens are held to their own mail whatever `read_binding` says.
    read_enforced: Vec<String>,
    /// Machines whose tokens may send only to the recipients on their senders' lists
    /// (`serve --limit-sends`, docs/broadcast-groups.md). Such a token is also held to its own
    /// machine's addresses on every route, and reads only its own machine's mail, whatever
    /// `--token-binding` and `--read-binding` say.
    send_limited: Vec<String>,
    /// Where the notice of a new list request goes (`serve --requests-to`), if anywhere.
    requests_to: Option<String>,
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
        // `group/` is where broadcast groups live; a token for that machine would own addresses there.
        if map.contains_key(crate::store::GROUP_MACHINE) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "the machine name `{}` is reserved for broadcast groups: no token may belong to it",
                    crate::store::GROUP_MACHINE
                ),
            ));
        }
        // file is machine -> token; index by token for lookup
        let tokens = map.into_iter().map(|(machine, token)| (token, machine)).collect();
        Ok(Auth {
            tokens,
            disabled: false,
            binding: Binding::Warn,
            read_binding: Binding::Warn,
            read_enforced: Vec::new(),
            send_limited: Vec::new(),
            requests_to: None,
            signers: crate::sign::Signers::none(),
        })
    }

    pub fn with_binding(self, binding: Binding) -> Auth {
        Auth { binding, ..self }
    }

    /// How far a token may read: `default` for every machine, and enforce for each one in `enforced`.
    /// A machine no token belongs to is an error naming it: a mistyped name would otherwise leave the
    /// token it was meant for unlimited, with nothing to show it.
    pub fn with_read_binding(self, default: Binding, enforced: &[String]) -> Result<Auth, String> {
        for m in enforced {
            if !self.tokens.values().any(|known| known == m) {
                return Err(format!("--read-enforce {m}: no token belongs to a machine of that name"));
            }
        }
        Ok(Auth { read_binding: default, read_enforced: enforced.to_vec(), ..self })
    }

    /// Limit the sends of these machines' tokens (`serve --limit-sends`). A machine no token belongs
    /// to is an error naming it, and so is a broker with no tokens at all: a limit that is not there
    /// must not look as if it were.
    pub fn with_send_limits(self, machines: &[String]) -> Result<Auth, String> {
        if !machines.is_empty() && self.disabled {
            return Err("--limit-sends needs --tokens: with --insecure-no-auth no token belongs to a machine, so nothing can be limited".into());
        }
        for m in machines {
            if !self.tokens.values().any(|known| known == m) {
                return Err(format!("--limit-sends {m}: no token belongs to a machine of that name"));
            }
        }
        Ok(Auth { send_limited: machines.to_vec(), ..self })
    }

    /// Where a new list request's notice is sent. `addr` must be one mailbox address.
    pub fn with_requests_to(self, addr: &str) -> Result<Auth, String> {
        let ok = addr.matches('/').count() == 1
            && !addr.contains('*')
            && !addr.starts_with('/')
            && !addr.ends_with('/')
            && !addr.chars().any(|c| c.is_whitespace() || c.is_control())
            && !crate::store::is_group_machine(addr);
        if !ok {
            return Err(format!("--requests-to {addr}: give one mailbox address such as machine-a/repo"));
        }
        Ok(Auth { requests_to: Some(addr.to_string()), ..self })
    }

    pub fn requests_to(&self) -> Option<&str> {
        self.requests_to.as_deref()
    }

    /// Is this token one whose sends are limited?
    pub fn token_is_limited(&self, bearer: Option<&str>) -> bool {
        bearer.and_then(|t| self.machine_for(t)).is_some_and(|m| self.send_limited.iter().any(|l| l == m))
    }

    /// Is a send as `from` under the limit: by this token's machine, or by the machine `from` is on?
    /// Either is enough, so a token cannot leave the limit by naming a sender on another machine, and
    /// an unlimited token cannot send as a limited machine's sender to get round its list.
    pub fn send_limit_applies(&self, bearer: Option<&str>, from: &str) -> bool {
        if self.disabled || self.send_limited.is_empty() {
            return false;
        }
        let theirs = from.split_once('/').map_or(from, |(m, _)| m);
        self.token_is_limited(bearer) || self.send_limited.iter().any(|l| l == theirs)
    }

    pub fn is_send_limited_machine(&self, machine: &str) -> bool {
        self.send_limited.iter().any(|l| l == machine)
    }

    /// The token binding that holds here. Always enforced when the bearer is a limited machine, whatever the mode.
    pub fn binding_for(&self, bearer: Option<&str>) -> Binding {
        if self.token_is_limited(bearer) {
            Binding::Enforce
        } else {
            self.binding
        }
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
        Auth {
            tokens: HashMap::new(),
            disabled: true,
            binding: Binding::Warn,
            read_binding: Binding::Warn,
            read_enforced: Vec::new(),
            send_limited: Vec::new(),
            requests_to: None,
            signers: crate::sign::Signers::none(),
        }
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

    /// What happens when this token reads another machine's mail. Only meaningful for a read that
    /// `mismatch` has already found to be one.
    pub fn read_binding(&self, bearer: Option<&str>) -> Binding {
        match bearer.and_then(|t| self.machine_for(t)) {
            Some(m) if self.read_enforced.iter().any(|e| e == m) || self.send_limited.iter().any(|e| e == m) => {
                Binding::Enforce
            }
            _ => self.read_binding,
        }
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
        Auth { tokens, disabled: false, ..Auth::disabled() }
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
