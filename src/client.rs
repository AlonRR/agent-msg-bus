//! Client half of the single binary: what a session actually calls.
//!
//! Blocking HTTP on purpose. The client path needs no async runtime, and a session invokes these
//! one command at a time from a shell.

use serde::Deserialize;
use std::time::Duration;

/// The deadline on every call unless a caller asks for a shorter one. Generous, because a CLI
/// command reading a long history is allowed to take a while; what it must never do is hang.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

pub struct Client {
    base: String,
    token: String,
    agent: ureq::Agent,
    timeout: Duration,
    /// When set, `send`, `replace`, `withdraw` and timers are signed with it. See `crate::sign`.
    signer: Option<ed25519_dalek::SigningKey>,
}

#[derive(Debug)]
pub enum ClientError {
    Http(String),
    Status(u16, String),
    /// No answer within the deadline. Kept apart from `Http` because a timed-out request may still
    /// have taken effect at the broker, which a refusal or a dead connection has not.
    Timeout(Duration),
    /// The broker was not reached: no name, or no connection. Kept apart from `Http`, which also
    /// carries answers this client cannot use, and a certificate that is not trusted, which is a
    /// setting to fix and not an outage.
    Unreached(String),
    /// The connection broke after it was made and before the whole reply was read, so like a
    /// timeout the request may still have taken effect.
    Lost(String),
}

impl ClientError {
    /// No answer from the broker itself, as against an answer that says no. Only this is what
    /// `crate::outbox` holds a message for.
    pub fn unreached(&self) -> bool {
        matches!(self, ClientError::Unreached(_)) || self.maybe_stored()
    }

    /// No answer, but the broker may have had the request. A 502, 503 or 504 is a gateway saying the
    /// broker behind it is not answering; the broker never gives one of these to `/send` itself.
    pub fn maybe_stored(&self) -> bool {
        matches!(self, ClientError::Lost(_) | ClientError::Timeout(_) | ClientError::Status(502..=504, _))
    }
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::Http(e) | ClientError::Unreached(e) | ClientError::Lost(e) => write!(f, "{e}"),
            // The status and the server's own reason are both surfaced. A rejected token must never
            // look like an idle bus - that indistinguishability is what let the old system sit
            // broken for five days.
            ClientError::Status(c, b) => write!(f, "HTTP {c}: {b}"),
            ClientError::Timeout(t) => write!(f, "no answer within {} ms (timed out)", t.as_millis()),
        }
    }
}

/// A timer route's answer, with an older broker's 404 said in words. The broker's own 404 (a
/// timer that is not held) carries a JSON error and passes through; a route that does not exist
/// answers with no body.
fn timers_route(
    r: Result<serde_json::Value, ClientError>,
) -> Result<serde_json::Value, ClientError> {
    match r {
        Err(ClientError::Status(404, body)) if !body.contains("error") => Err(ClientError::Http(
            "this broker has no timers: `send --at/--in` and `remind` need broker 0.4.37 or later".into(),
        )),
        other => other,
    }
}

/// A route that changes or asks about a sent message, with an older broker's 404 said in words. The
/// broker's own 404 (no such message) carries a JSON error and passes through; a route that does not
/// exist answers with no body.
fn editable_route(
    r: Result<serde_json::Value, ClientError>,
) -> Result<serde_json::Value, ClientError> {
    match r {
        Err(ClientError::Status(404, body)) if !body.contains("error") => Err(ClientError::Http(
            "this broker predates `withdraw`, `status` and `send --replaces`: update the broker first".into(),
        )),
        other => other,
    }
}

/// Was this a deadline expiring, rather than a refusal or a broken connection? ureq reports a
/// timeout as an I/O error somewhere in the source chain, so walk it.
fn is_timeout(e: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur = Some(e);
    while let Some(err) = cur {
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            if matches!(io.kind(), std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock) {
                return true;
            }
        }
        cur = err.source();
    }
    false
}

impl std::error::Error for ClientError {}

#[derive(Debug, Deserialize)]
pub struct PeersOut {
    pub live: Vec<String>,
    pub known: Vec<KnownPeer>,
}

#[derive(Debug, Deserialize)]
pub struct KnownPeer {
    pub addr: String,
    #[serde(default)]
    pub version: String,
    pub machine: String,
    pub repo: String,
    pub cwd: String,
    pub live: bool,
    pub pending: usize,
    #[serde(default)]
    pub aliases: Vec<String>,
}

impl Client {
    pub fn new(base: &str, token: &str) -> Client {
        Client::with_timeout(base, token, DEFAULT_TIMEOUT)
    }

    /// A client whose every call gives up after `timeout`: connecting, sending and reading the
    /// reply together. The SessionStart hook uses a short one, because Claude Code kills the hook
    /// outright at its own limit and the session then starts with no banner at all.
    pub fn with_timeout(base: &str, token: &str, timeout: Duration) -> Client {
        Client {
            base: base.trim_end_matches('/').to_string(),
            token: token.to_string(),
            agent: ureq::AgentBuilder::new().timeout(timeout).build(),
            timeout,
            signer: None,
        }
    }

    /// A client that trusts what `tls` trusts. See `crate::tls` and `Client::configured`.
    pub fn with_tls(
        base: &str,
        token: &str,
        timeout: Duration,
        tls: std::sync::Arc<rustls::ClientConfig>,
    ) -> Client {
        Client {
            base: base.trim_end_matches('/').to_string(),
            token: token.to_string(),
            agent: ureq::AgentBuilder::new().timeout(timeout).tls_config(tls).build(),
            timeout,
            signer: None,
        }
    }

    /// The client every command uses: `ca_file`, when set, is trusted alongside the public roots.
    /// An unusable `ca_file` is an error here, before any request, naming the file.
    pub fn configured(
        base: &str,
        token: &str,
        timeout: Duration,
        ca_file: &str,
    ) -> Result<Client, String> {
        let ca = (!ca_file.is_empty()).then(|| std::path::Path::new(ca_file));
        Ok(Client::with_tls(base, token, timeout, crate::tls::client_config(ca)?))
    }

    /// Sign what this client sends that a keyed address needs signed: `/send`, `/replace`,
    /// `/withdraw`, `/timer` and `/timer/cancel`. A request is signed afresh each time, with the time it is made.
    pub fn with_signing_key(self, key: ed25519_dalek::SigningKey) -> Client {
        Client { signer: Some(key), ..self }
    }

    /// `body` with `sig` and `signed_at` added, when this client holds a key. The fields signed are
    /// the ones the request carries, so it is built from the same values as `body`.
    fn signed(&self, mut body: serde_json::Value, f: &crate::sign::Fields) -> serde_json::Value {
        if let Some(key) = &self.signer {
            let at = time::OffsetDateTime::now_utc().unix_timestamp();
            body["signed_at"] = at.into();
            body["sig"] = crate::sign::sign(key, f, at).into();
        }
        body
    }

    fn post(&self, path: &str, body: serde_json::Value) -> Result<serde_json::Value, ClientError> {
        let r = self
            .agent
            .post(&format!("{}{}", self.base, path))
            .set("Authorization", &format!("Bearer {}", self.token))
            .send_json(body);
        let v = self.finish(r)?;
        // Printed for every write, here in one place: a broker in warn mode lets a token act for
        // another machine's address and says so only in the reply, and the sender is the one who
        // can fix it. Before enforce is switched on, this line is how a misconfigured machine finds
        // out.
        if let Some(w) = v.get("binding_warning").and_then(|x| x.as_str()) {
            eprintln!("agent-msg-bus: WARNING: {w}");
        }
        Ok(v)
    }

    fn get(&self, path: &str) -> Result<serde_json::Value, ClientError> {
        let r = self
            .agent
            .get(&format!("{}{}", self.base, path))
            .set("Authorization", &format!("Bearer {}", self.token))
            .call();
        self.finish(r)
    }

    /// One place that turns ureq's outcome into ours, so a timeout is recognised on every route,
    /// including one that expires while the body is still being read.
    fn finish(
        &self,
        r: Result<ureq::Response, ureq::Error>,
    ) -> Result<serde_json::Value, ClientError> {
        match r {
            Ok(r) => r.into_json().map_err(|e| {
                use std::io::ErrorKind as K;
                if is_timeout(&e) {
                    ClientError::Timeout(self.timeout)
                } else if matches!(e.kind(), K::UnexpectedEof | K::ConnectionReset | K::ConnectionAborted | K::BrokenPipe) {
                    ClientError::Lost(e.to_string())
                } else {
                    ClientError::Http(e.to_string())
                }
            }),
            Err(ureq::Error::Status(code, r)) => {
                Err(ClientError::Status(code, r.into_string().unwrap_or_default()))
            }
            Err(ureq::Error::Transport(t)) => {
                if is_timeout(&t) {
                    Err(ClientError::Timeout(self.timeout))
                } else {
                    use ureq::ErrorKind as K;
                    let why = t.to_string();
                    let untrusted = crate::tls::hint(&why).is_some();
                    let why = crate::tls::with_hint(why);
                    Err(match t.kind() {
                        K::Dns | K::ConnectionFailed if !untrusted => ClientError::Unreached(why),
                        K::Io if !untrusted => ClientError::Lost(why),
                        _ => ClientError::Http(why),
                    })
                }
            }
        }
    }

    /// The broker's build, or `None` if it cannot be reached or is too old to report one.
    ///
    /// `None` is a real answer and not an error: every broker built before versions were on the
    /// wire returns a `/health` without the field, and that is exactly the case a version check
    /// most wants to name.
    pub fn broker_version(&self) -> Option<String> {
        self.broker_health()?.get("version")?.as_str().map(|s| s.to_string())
    }

    /// The broker's raw `/health`, or `None` if it could not be reached.
    ///
    /// Kept separate from `broker_version` because the two `None`s mean very different things and
    /// collapsing them loses the more interesting one: a broker that ANSWERS but reports no version
    /// is a pre-0.2.0 broker, which is a fact worth telling someone, while a broker that cannot be
    /// reached is not evidence about its build at all.
    pub fn broker_health(&self) -> Option<serde_json::Value> {
        self.get("/health").ok()
    }

    pub fn register(
        &self,
        addr: &str,
        session_id: &str,
        machine: &str,
        repo: &str,
        cwd: &str,
        pid: i64,
    ) -> Result<(), ClientError> {
        // `version` is attached HERE rather than taken as a parameter, deliberately. It is the build
        // of the binary actually making the request, so no caller can pass a stale or wrong one, and
        // there is no code path that forgets to send it.
        self.post(
            "/register",
            serde_json::json!({
                "addr": addr, "session_id": session_id, "machine": machine,
                "repo": repo, "cwd": cwd, "pid": pid, "version": crate::VERSION
            }),
        )?;
        Ok(())
    }

    pub fn send(
        &self,
        from: &str,
        to: &str,
        kind: &str,
        subject: &str,
        body: &str,
        reply_to: &str,
    ) -> Result<String, ClientError> {
        self.send_asking(from, to, kind, subject, body, reply_to, false, None)
    }

    /// `send`, optionally asking for a delivery receipt. A broker that predates receipts ignores the
    /// request, and says nothing; its reply lacks `receipt: true`, which is how that is caught here.
    ///
    /// With `key`, a send repeated with the same key and content returns the first one's id and
    /// stores nothing. A broker that predates keys is caught the same way, but is an error: a caller
    /// that resends on the strength of the key would store a duplicate each time.
    #[allow(clippy::too_many_arguments)]
    pub fn send_asking(
        &self,
        from: &str,
        to: &str,
        kind: &str,
        subject: &str,
        body: &str,
        reply_to: &str,
        receipt: bool,
        key: Option<&str>,
    ) -> Result<String, ClientError> {
        let v = self.send_reply(from, to, kind, subject, body, reply_to, receipt, key)?;
        sent_id(to, receipt, key.is_some(), &v)
    }

    /// `/send`, signed when this client holds a key, and the broker's reply as it came: `sent_id`
    /// reads it.
    #[allow(clippy::too_many_arguments)]
    pub fn send_reply(
        &self,
        from: &str,
        to: &str,
        kind: &str,
        subject: &str,
        body: &str,
        reply_to: &str,
        receipt: bool,
        key: Option<&str>,
    ) -> Result<serde_json::Value, ClientError> {
        let mut msg = serde_json::json!({
            "from": from, "to": to, "kind": kind,
            "subject": subject, "body": body, "reply_to": reply_to
        });
        if receipt {
            msg["receipt"] = true.into();
        }
        if let Some(key) = key {
            msg["key"] = key.into();
        }
        let msg = self.signed(
            msg,
            &crate::sign::Fields {
                route: "send",
                from,
                to,
                kind,
                subject,
                body,
                reply_to,
                receipt,
                key: key.unwrap_or_default(),
                ..Default::default()
            },
        );
        self.post("/send", msg)
    }

    /// Take back message `id`, which `from` sent and its recipient has not acked. `Ok(true)` when it
    /// was withdrawn now, `Ok(false)` when it already was.
    pub fn withdraw(&self, from: &str, id: &str) -> Result<bool, ClientError> {
        let body = self.signed(
            serde_json::json!({"from": from, "id": id}),
            &crate::sign::Fields { route: "withdraw", from, target: id, ..Default::default() },
        );
        let v = editable_route(self.post("/withdraw", body))?;
        Ok(!v.get("already").and_then(|x| x.as_bool()).unwrap_or(false))
    }

    /// Send `body` as the replacement of message `replaces`, which `from` sent and its recipient
    /// has not acked: the old one is withdrawn in the same step. Returns the new message's id.
    #[allow(clippy::too_many_arguments)]
    pub fn replace(
        &self,
        from: &str,
        to: &str,
        kind: &str,
        subject: &str,
        body: &str,
        reply_to: &str,
        replaces: &str,
        receipt: bool,
    ) -> Result<String, ClientError> {
        let msg = self.signed(
            serde_json::json!({
                "from": from, "to": to, "kind": kind, "subject": subject, "body": body,
                "reply_to": reply_to, "replaces": replaces, "receipt": receipt
            }),
            &crate::sign::Fields {
                route: "replace",
                from,
                to,
                kind,
                subject,
                body,
                reply_to,
                receipt,
                target: replaces,
                ..Default::default()
            },
        );
        let v = editable_route(self.post("/replace", msg))?;
        group_ack(to, &v)?;
        if let Some(note) = v.get("note").and_then(|x| x.as_str()) {
            eprintln!("agent-msg-bus: {note}");
        }
        Ok(v.get("id").and_then(|x| x.as_str()).unwrap_or_default().to_string())
    }

    /// Where message `id` stands, for `from`, who sent it: `{id, state, replaced_by?}`.
    pub fn status(&self, from: &str, id: &str) -> Result<serde_json::Value, ClientError> {
        editable_route(self.get(&format!("/status?id={}&from={}", urlencode(id), urlencode(from))))
    }

    pub fn ack(&self, addr: &str, up_to_id: &str) -> Result<(), ClientError> {
        self.ack_by(addr, up_to_id, None)
    }

    /// `ack`, naming the acking session's own address (`by`). The broker leaves that session's
    /// socket out of the `cursor` frame the ack makes, and records it as `handled_by` on each
    /// drained copy the ack is the first to pass. A broker that does not know `by` ignores it.
    pub fn ack_by(&self, addr: &str, up_to_id: &str, by: Option<&str>) -> Result<(), ClientError> {
        let mut body = serde_json::json!({"addr": addr, "up_to_id": up_to_id});
        if let Some(b) = by {
            body["by"] = b.into();
        }
        self.post("/ack", body)?;
        Ok(())
    }

    /// Does this broker serve session addresses (the 0.5.0 gate)? Asked of `/health`, never assumed.
    /// Only a session-shaped name needs the question, and the agent keeps its connection alive, so
    /// the two or three requests a covering command makes share one.
    pub fn session_gate(&self) -> crate::hook::Gate {
        crate::hook::broker_gate(self.broker_health().as_ref())
    }

    /// What is unread in `addr`'s mailbox and in the repo mailbox `repo` it is a member of, as one
    /// list oldest first, each message with the mailbox it is in, and the two totals added. A
    /// message that is in both (a drained name resolves to the repo mailbox) is listed once, under
    /// the first. `limit` bounds the list, not either mailbox, so the oldest `limit` of the whole
    /// are shown and acking up to the last skips nothing.
    pub fn read_unread_covering(
        &self,
        addr: &str,
        repo: &str,
        limit: usize,
    ) -> Result<(Vec<(crate::store::Message, String)>, usize), ClientError> {
        let (own, own_total) = self.read_unread(addr, limit)?;
        let (shared, shared_total) = self.read_unread_shared(repo, limit)?;
        let (merged, dups) = merge_by_id(own, addr, shared, repo);
        let total = (own_total + shared_total).saturating_sub(dups);
        Ok((merged.into_iter().take(limit).collect(), total))
    }

    /// `read`'s stored log, for both mailboxes, oldest first, the newest `limit` of the two.
    pub fn read_covering(
        &self,
        addr: &str,
        repo: &str,
        since: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(crate::store::Message, String)>, ClientError> {
        let own = self.read(addr, since, limit)?;
        let shared = self.read(repo, since, limit)?;
        let (mut merged, _) = merge_by_id(own, addr, shared, repo);
        if merged.len() > limit {
            merged = merged.split_off(merged.len() - limit);
        }
        Ok(merged)
    }

    /// Ack `up_to_id` across `addr`'s mailbox and the repo mailbox `repo`, without moving the repo's
    /// shared cursor further than the caller's own view of it.
    ///
    /// The session's own mailbox is acked to `up_to_id` as an ack always was. The repo mailbox is
    /// acked only to the newest unread message in it at or before `up_to_id`, and not at all when
    /// there is none: its cursor is shared, so moving it past mail the caller was never shown
    /// would hide that mail from every other session in the repo. Returns what was acked where.
    pub fn ack_covering(
        &self,
        addr: &str,
        repo: &str,
        up_to_id: &str,
        by: &str,
    ) -> Result<Vec<(String, String)>, ClientError> {
        // The repo's unread ids first, so a failure to read it leaves nothing half done.
        let (shared, _) = self.read_unread_shared(repo, ACK_SCAN)?;
        let repo_target = shared.iter().map(|m| m.id.as_str()).filter(|id| *id <= up_to_id).max().map(str::to_string);
        self.ack_by(addr, up_to_id, Some(by))?;
        let mut done = vec![(addr.to_string(), up_to_id.to_string())];
        if let Some(id) = repo_target {
            self.ack_by(repo, &id, Some(by))?;
            done.push((repo.to_string(), id));
        }
        Ok(done)
    }

    /// Stored history for an address. Does not consume or advance the cursor.
    pub fn read(
        &self,
        addr: &str,
        since: Option<&str>,
        limit: usize,
    ) -> Result<Vec<crate::store::Message>, ClientError> {
        let mut path = format!("/messages?addr={}&limit={}", urlencode(addr), limit);
        if let Some(s) = since {
            path.push_str(&format!("&since={}", urlencode(s)));
        }
        let v = self.get(&path)?;
        serde_json::from_value(v.get("messages").cloned().unwrap_or_default())
            .map_err(|e| ClientError::Http(e.to_string()))
    }

    /// Every copy the broker made when it drained `addr`'s mail into its repo mailbox, acked or not,
    /// with who handled each. Refuses a reply that does not confirm the flag was honoured: a broker
    /// without the drain ignores `drained=1` and returns the log, which is not this.
    pub fn read_drained(&self, addr: &str, limit: usize) -> Result<Vec<crate::store::Message>, ClientError> {
        let v = self.get(&format!("/messages?addr={}&limit={}&drained=1", urlencode(addr), limit))?;
        if v.get("drained") != Some(&serde_json::Value::Bool(true)) {
            return Err(ClientError::Http(
                "this broker does not list drained copies (it predates the drain): upgrade it".into(),
            ));
        }
        serde_json::from_value(v.get("messages").cloned().unwrap_or_default())
            .map_err(|e| ClientError::Http(e.to_string()))
    }

    /// What the cursor says is pending, oldest first, and how many are pending in total.
    ///
    /// Refuses a reply that does not confirm the flag was honoured: a broker older than 0.4.23
    /// ignores `unread=1` and returns the full log, which is exactly what this exists to avoid.
    pub fn read_unread(
        &self,
        addr: &str,
        limit: usize,
    ) -> Result<(Vec<crate::store::Message>, usize), ClientError> {
        let v = self.get(&format!("/messages?addr={}&limit={}&unread=1", urlencode(addr), limit))?;
        unread_reply(&v).map_err(ClientError::Http)
    }

    /// `read_unread` of the repo mailbox a session address also reads. A session registers only its
    /// own address, so where nobody has registered the repo's there is no such mailbox: nothing is
    /// unread in it. Only the broker's own answer saying so counts; any other failure is one.
    fn read_unread_shared(
        &self,
        repo: &str,
        limit: usize,
    ) -> Result<(Vec<crate::store::Message>, usize), ClientError> {
        match self.read_unread(repo, limit) {
            Err(ClientError::Status(404, why)) if why.contains("no registration answers to") => Ok((Vec::new(), 0)),
            r => r,
        }
    }

    pub fn prune(
        &self,
        days: i64,
        provisional_hours: i64,
        dry_run: bool,
    ) -> Result<Vec<String>, ClientError> {
        let v = self.post(
            "/prune",
            serde_json::json!({
                "older_than_days": days,
                "provisional_hours": provisional_hours,
                "dry_run": dry_run
            }),
        )?;
        let key = if dry_run { "would_forget" } else { "forgot" };
        Ok(v.get(key)
            .and_then(|x| x.as_array())
            .map(|a| a.iter().filter_map(|s| s.as_str().map(String::from)).collect())
            .unwrap_or_default())
    }

    /// Make `to` answer to `from` as well, and inherit its reading position.
    pub fn migrate(&self, from: &str, to: &str) -> Result<(usize, String), ClientError> {
        let v = self.post("/migrate", serde_json::json!({"from": from, "to": to}))?;
        Ok((
            v.get("pending_now").and_then(|x| x.as_u64()).unwrap_or(0) as usize,
            v.get("adopted_cursor").and_then(|x| x.as_str()).unwrap_or("").to_string(),
        ))
    }

    /// Mail addressed to something no registration answers to.
    pub fn orphans(&self, limit: usize) -> Result<Vec<crate::store::Message>, ClientError> {
        let v = self.get(&format!("/orphans?limit={limit}"))?;
        serde_json::from_value(v.get("orphans").cloned().unwrap_or_default())
            .map_err(|e| ClientError::Http(e.to_string()))
    }

    pub fn delete_orphan(&self, id: &str) -> Result<bool, ClientError> {
        let v = self.post("/orphans/delete", serde_json::json!({"id": id}))?;
        Ok(v.get("deleted").and_then(|x| x.as_bool()).unwrap_or(false))
    }

    pub fn forget(&self, addr: &str) -> Result<bool, ClientError> {
        let v = self.post("/forget", serde_json::json!({"addr": addr}))?;
        // Retiring an address strands anything still queued for it. Say so at the moment it happens.
        if let Some(note) = v.get("note").and_then(|x| x.as_str()) {
            eprintln!("agent-msg-bus: {note}");
        }
        Ok(v.get("forgotten").and_then(|x| x.as_bool()).unwrap_or(false))
    }

    pub fn peers(&self, all: bool) -> Result<PeersOut, ClientError> {
        let v = self.get(if all { "/peers?all=1" } else { "/peers" })?;
        serde_json::from_value(v).map_err(|e| ClientError::Http(e.to_string()))
    }

    /// Which addresses on `machine` (the token's own when `None`) have unread mail of `kinds`
    /// (comma-separated), as the broker's `/pending` gives it. A broker older than the route answers
    /// 404, which is said as the version needed rather than passed on as a bare status.
    pub fn pending(&self, machine: Option<&str>, kinds: &str) -> Result<serde_json::Value, ClientError> {
        let mut path = format!("/pending?kinds={}", urlencode(kinds));
        if let Some(m) = machine {
            path.push_str(&format!("&machine={}", urlencode(m)));
        }
        match self.get(&path) {
            Err(ClientError::Status(404, _)) => Err(ClientError::Http(
                "this broker has no /pending route: `peers --pending` needs broker 0.4.35 or later".into(),
            )),
            other => other,
        }
    }

    /// Hold a message until `at` (an RFC 3339 time with its zone) or `in_secs` from now on the
    /// broker's clock. Returns the timer's id and when it is due.
    #[allow(clippy::too_many_arguments)]
    pub fn set_timer(
        &self,
        from: &str,
        to: &str,
        kind: &str,
        subject: &str,
        body: &str,
        reply_to: &str,
        at: Option<&str>,
        in_secs: Option<u64>,
    ) -> Result<(String, String), ClientError> {
        let in_secs_text = in_secs.map(|s| s.to_string()).unwrap_or_default();
        let msg = self.signed(
            serde_json::json!({
                "from": from, "to": to, "kind": kind, "subject": subject, "body": body,
                "reply_to": reply_to, "at": at, "in_secs": in_secs
            }),
            &crate::sign::Fields {
                route: "timer",
                from,
                to,
                kind,
                subject,
                body,
                reply_to,
                at: at.unwrap_or_default(),
                in_secs: &in_secs_text,
                ..Default::default()
            },
        );
        let v = self.post("/timer", msg);
        let v = timers_route(v)?;
        group_ack(to, &v)?;
        if let Some(note) = v.get("note").and_then(|x| x.as_str()) {
            eprintln!("agent-msg-bus: {note}");
        }
        let field = |k: &str| v.get(k).and_then(|x| x.as_str()).unwrap_or_default().to_string();
        Ok((field("id"), field("due")))
    }

    /// Ask the owner to add or remove `entry` on `list` (`group/<name>` or `send/<addr>`), for
    /// `addr`. Stored and nothing more: it changes nothing until the owner approves it at the host.
    /// Returns the broker's answer, `{request, state, duplicate, notified, ...}`. A broker without
    /// requests answers 404, which is an error rather than a request that was never stored.
    pub fn list_request(
        &self,
        addr: &str,
        list: &str,
        action: &str,
        entry: &str,
        reason: &str,
    ) -> Result<serde_json::Value, ClientError> {
        let v = self.post(
            "/list/request",
            serde_json::json!({"addr": addr, "list": list, "action": action, "entry": entry, "reason": reason}),
        )?;
        if v.get("request").is_none() {
            return Err(ClientError::Http("this broker did not answer with a request id: it may not support list requests".into()));
        }
        Ok(v)
    }

    /// Timers `addr` set, or that are held for it, soonest first.
    pub fn timers(&self, addr: &str) -> Result<Vec<crate::store::Timer>, ClientError> {
        let v = timers_route(self.get(&format!("/timers?addr={}", urlencode(addr))))?;
        serde_json::from_value(v.get("timers").cloned().unwrap_or_default())
            .map_err(|e| ClientError::Http(e.to_string()))
    }

    /// Drop a timer `addr` set.
    pub fn cancel_timer(&self, addr: &str, id: &str) -> Result<(), ClientError> {
        let body = self.signed(
            serde_json::json!({"addr": addr, "id": id}),
            &crate::sign::Fields { route: "timer/cancel", from: addr, target: id, ..Default::default() },
        );
        timers_route(self.post("/timer/cancel", body))?;
        Ok(())
    }

    /// The URL a session hands to `Monitor({ws: …})`, for a broker reached over plain http.
    ///
    /// Refused for an https broker. Its `/sub` takes the token in an `Authorization` header, which
    /// a URL cannot carry, and a URL with the token in its query lands in the TLS front's access
    /// log: the leak 0.4.26 removed from the relay. A `ws://` URL to a TLS port would not connect
    /// either. `watch` reaches an https broker through the relay, with the token in the header.
    pub fn sub_url(&self, addr: &str) -> Result<String, String> {
        if self.base.starts_with("https://") {
            return Err(format!(
                "sub-url has no URL to give for an https broker ({}). Its /sub takes the token in an \
                 Authorization header, which a URL cannot carry, and a token in the URL would be \
                 written to the TLS front's access log. Use `agent-msg-bus watch {addr}`, which \
                 goes through this machine's relay.",
                self.base
            ));
        }
        let host = self.base.strip_prefix("http://").unwrap_or(&self.base);
        Ok(format!("ws://{}/sub?addr={}&token={}", host, urlencode(addr), urlencode(&self.token)))
    }
}

/// How many of the repo mailbox's unread messages `ack_covering` looks at to place its cursor.
const ACK_SCAN: usize = 1000;

/// Two mailboxes' messages as one list, oldest first, each tagged with its mailbox, a message in
/// both listed once under `first`. Also how many were in both.
fn merge_by_id(
    first_msgs: Vec<crate::store::Message>,
    first: &str,
    second_msgs: Vec<crate::store::Message>,
    second: &str,
) -> (Vec<(crate::store::Message, String)>, usize) {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    let mut dups = 0;
    for (m, mb) in first_msgs
        .into_iter()
        .map(|m| (m, first))
        .chain(second_msgs.into_iter().map(|m| (m, second)))
    {
        if seen.insert(m.id.clone()) {
            out.push((m, mb.to_string()));
        } else {
            dups += 1;
        }
    }
    out.sort_by(|a, b| a.0.id.cmp(&b.0.id));
    (out, dups)
}

/// Accept a `/messages?unread=1` reply only if the broker says it honoured the flag.
fn unread_reply(v: &serde_json::Value) -> Result<(Vec<crate::store::Message>, usize), String> {
    if v.get("unread").and_then(|x| x.as_bool()) != Some(true) {
        return Err("this broker does not serve --unread (it needs 0.4.23 or later) and returned \
                    the full log instead, which would be printed as unread. `peers` shows the \
                    unread count; `read <addr> --since <the id you last acked>` lists what came \
                    after it."
            .to_string());
    }
    let msgs = serde_json::from_value(v.get("messages").cloned().unwrap_or_default())
        .map_err(|e| e.to_string())?;
    let total = v.get("total").and_then(|x| x.as_u64()).unwrap_or(0) as usize;
    Ok((msgs, total))
}

/// The id a `/send` reply gives, after checking that the broker did what was asked of it, with what
/// it said printed. `own_key`: the key was the caller's (`--key`), so a broker that ignored it is an
/// error. A key the outbox made itself is only a guard, and a broker without keys takes the message
/// as it always did.
pub fn sent_id(to: &str, receipt: bool, own_key: bool, v: &serde_json::Value) -> Result<String, ClientError> {
    group_ack(to, v)?;
    if own_key && v.get("key").and_then(|x| x.as_bool()) != Some(true) {
        return Err(ClientError::Http(format!(
            "this broker does not support --key, so the message may have been stored without its \
             key (id {}): sending it again would store a second copy",
            v.get("id").and_then(|x| x.as_str()).unwrap_or("not given")
        )));
    }
    if receipt && v.get("receipt").and_then(|x| x.as_bool()) != Some(true) {
        eprintln!("agent-msg-bus: this broker does not send receipts: none will arrive for this message");
    }
    // Surface the broker's explanation when nothing was pushed live, so `pushed_to: 0` stops
    // being mistaken for a delivery failure.
    if let Some(note) = v.get("note").and_then(|x| x.as_str()) {
        eprintln!("agent-msg-bus: {note}");
    }
    Ok(v.get("id").and_then(|x| x.as_str()).unwrap_or_default().to_string())
}

/// A broker that predates groups stores mail to `group/<name>` for nobody and answers as for any
/// send, so the reply must say `"group": true`; without it the message went nowhere.
fn group_ack(to: &str, v: &serde_json::Value) -> Result<(), ClientError> {
    if crate::store::is_group_address(to) && v.get("group").and_then(|x| x.as_bool()) != Some(true) {
        return Err(ClientError::Http(format!(
            "this broker does not support groups, so the message to {to} was stored for nobody (id {}): nothing will receive it",
            v.get("id").and_then(|x| x.as_str()).unwrap_or("not given")
        )));
    }
    Ok(())
}

pub fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod unread_reply_tests {
    use super::unread_reply;

    /// A broker older than 0.4.23 does not know `unread=1` and answers with the address's whole
    /// log. Printing that as "unread" would be the exact confusion `--unread` exists to remove,
    /// so the client refuses unless the broker says it honoured the flag.
    #[test]
    fn a_reply_that_did_not_honour_unread_is_refused_not_printed() {
        let old = serde_json::json!({"messages": []});
        let err = unread_reply(&old).unwrap_err();
        assert!(err.contains("--unread"), "does not name the flag: {err}");
        assert!(err.contains("full log"), "does not say what the broker returned instead: {err}");
    }

    #[test]
    fn an_honoured_reply_yields_the_messages_and_the_total() {
        let new = serde_json::json!({"messages": [], "unread": true, "total": 7});
        let (msgs, total) = unread_reply(&new).unwrap();
        assert!(msgs.is_empty());
        assert_eq!(total, 7);
    }
}

#[cfg(test)]
mod timeout_tests {
    use super::{Client, ClientError};
    use std::time::{Duration, Instant};

    /// Reported 7 Oct 2026: the SessionStart hook's broker calls had no deadline, so a broker that
    /// accepted the connection and then stalled held the hook until Claude Code killed it at 15 s,
    /// and the session started with no banner at all. A stall has to come back as a timeout, fast,
    /// and be distinguishable from a refusal - a timed-out register may still have landed.
    #[test]
    fn a_broker_that_accepts_and_never_answers_is_a_timeout_not_a_hang() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            // Accept and hold every connection, never writing a byte.
            let mut held = Vec::new();
            for s in listener.incoming() {
                held.push(s);
            }
        });
        let c = Client::with_timeout(&format!("http://{addr}"), "", Duration::from_millis(300));
        let t0 = Instant::now();
        let err = c.register("machine-a/x", "", "machine-a", "", "", 0).unwrap_err();
        assert!(t0.elapsed() < Duration::from_secs(3), "the stall was not cut short: {:?}", t0.elapsed());
        assert!(matches!(err, ClientError::Timeout(_)), "a stall was not reported as a timeout: {err}");
    }
}
