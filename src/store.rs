//! Durable message store.
//!
//! Delivery is **cursor-based**: a message is stored once with its `to` pattern, and each address
//! keeps a cursor. Pending = messages matching the pattern with `id > cursor`. Ack advances the
//! cursor. This is the shape the old file bus used, moved server-side where it is transactional and
//! testable instead of being spread across PowerShell, bash and a sync engine.
//!
//! The broker is the **only writer**. That alone removes the failure that cost the old bus real
//! messages: two processes appending to one file both seeking to the same end-of-file offset, each
//! reporting success, one silently overwriting the other.

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

pub type Result<T> = std::result::Result<T, rusqlite::Error>;

/// Monotonic tiebreaker so two messages minted in the same millisecond still sort deterministically.
static SEQ: AtomicU64 = AtomicU64::new(0);

impl Message {
    /// Kind `timer`: delivered to its own sender even when addressed by a pattern or a group, so
    /// a session's reminder arrives however it was addressed.
    pub fn is_reminder(&self) -> bool {
        self.kind == "timer"
    }

    /// Addressed by the sender to its own address: delivered like any other mail.
    pub fn is_to_self(&self) -> bool {
        is_self_send(&self.from, &self.to)
    }
}

/// Is `to` the sender's own address, exactly? A pattern or a group that only matches the sender is
/// not: a sender is never sent its own broadcast.
pub fn is_self_send(from: &str, to: &str) -> bool {
    from == to && !to.contains('*') && !is_group_address(to)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Message {
    pub id: String,
    pub ts: String,
    pub from: String,
    pub to: String,
    pub kind: String,
    pub subject: String,
    pub body: String,
    pub reply_to: String,
    /// When the sender withdrew it. Absent from the JSON until it happens, so a reader that never
    /// heard of withdrawal sees the shape it always did. A withdrawn message is kept, never deleted,
    /// and is shown only in the stored log, marked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withdrawn_at: Option<String>,
    /// The id of the message this one replaced. Absent unless it is a replacement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces: Option<String>,
    /// The address whose key verified this message's signature. Absent unless it was verified, so a
    /// reader that never heard of signing sees the shape it always did. Set only by the broker, on
    /// the request that made the message; a replacement is never given its predecessor's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_by: Option<String>,
    /// Set on a copy the broker made when it drained a gone session's mail into its repo mailbox:
    /// the session address the mail was addressed to. Absent on every other message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drained_from: Option<String>,
    /// On a drained copy, the id the message had in the session's mailbox, which its sender holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_id: Option<String>,
    /// On a drained copy, the session whose `ack` first passed it (`ack` with `by`), and when.
    /// Absent until then, and for an ack that named nobody.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handled_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handled_at: Option<String>,
    /// For a message sent to a group (`group/<name>`): the member addresses and patterns at the
    /// moment it was sent. It reaches exactly these, never the group's name read as an address, and
    /// the list is not shown to anyone, so it is off the wire (`serde(skip)`): a reader sees only
    /// `to`. `None` for every other message.
    #[serde(skip)]
    pub group_members: Option<Vec<String>>,
}

/// What `row_sent_by` found.
struct SentRow {
    sender: String,
    /// Where the sender addressed it.
    recipient: String,
    withdrawn: bool,
    /// The message to act on: the id asked about, or, when that message was drained, its copy in the
    /// repo mailbox. After a drain the original looks acked (its session's cursor moved past it) and
    /// is no longer where the recipient reads, so withdraw, replace and status follow it to the copy.
    acting_id: String,
    /// The recipient whose mailbox `acting_id` is in: the copy's, or the same as `recipient`.
    acked_in: String,
    /// The group snapshot of the message `acked_in` stands for: that of the original, none for a copy.
    acked_members: Option<Vec<String>>,
}

fn message_row(r: &rusqlite::Row) -> rusqlite::Result<Message> {
    Ok(Message {
        id: r.get(0)?,
        ts: r.get(1)?,
        from: r.get(2)?,
        to: r.get(3)?,
        kind: r.get(4)?,
        subject: r.get(5)?,
        body: r.get(6)?,
        reply_to: r.get(7)?,
        withdrawn_at: r.get(8)?,
        replaces: r.get(9)?,
        signed_by: r.get(10)?,
        drained_from: r.get(11)?,
        original_id: r.get(12)?,
        handled_by: r.get(13)?,
        handled_at: r.get(14)?,
        group_members: r.get::<_, Option<String>>(15)?.map(|s| s.split('\n').map(str::to_string).collect()),
    })
}

/// The columns `message_row` reads, in its order. One list, so a column added to `Message` cannot
/// be missed by one of the queries that build it.
const MESSAGE_COLS: &str = "id, ts, sender, recipient, kind, subject, body, reply_to, withdrawn_at, \
     replaces, signed_by, drained_from, original_id, handled_by, handled_at, group_members";

/// The address delivery receipts come from. No client can send as it (`/send` refuses it), so a
/// receipt is the broker's word and never a sender's claim. Not under any machine's name, so no
/// token is bound to it and a reply to it reaches no one.
pub const RECEIPT_FROM: &str = "broker/receipt";

/// The kind of a delivery receipt. Only the broker makes one.
pub const RECEIPT_KIND: &str = "receipt";

/// The address `drained` notices come from. Like `RECEIPT_FROM`, no client can send as it.
pub const DRAIN_FROM: &str = "broker/drain";

/// The kind of the notice a returning session is sent. Only the broker makes one.
pub const DRAIN_KIND: &str = "drained";

/// Is `addr` the session address of repo mailbox `repo`: `<repo>.<id8>`, eight lowercase hex digits
/// (the first eight characters of a Claude Code session id)? Only such an address is drained. A
/// pinned address is a name somebody chose, and it never drains; the `.role` form `<repo>.<role>`
/// is a pin, so it must not match.
pub fn is_session_address_of(addr: &str, repo: &str) -> bool {
    let Some(rest) = addr.strip_prefix(repo).and_then(|r| r.strip_prefix('.')) else {
        return false;
    };
    rest.len() == 8 && rest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Why a sender's change to a message was refused. `Display` says it in words for the caller.
#[derive(Debug, Clone, PartialEq)]
pub enum Refusal {
    /// No message has that id.
    NotFound,
    /// A timer or reminder id: not mail until it is due, and it is cancelled, not withdrawn.
    Timer,
    /// Only the address that sent a message can change it.
    NotSender,
    /// The recipient's mailbox has acked it, or something after it: they may have acted on it.
    Acked,
    /// Already withdrawn (or already replaced), so there is nothing to replace.
    Withdrawn,
    /// A replacement goes to the same recipient as what it replaces.
    OtherRecipient,
    /// The replacement is for a group that is unknown or has no members now.
    NoGroup(String),
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Refusal::NotFound => "no message has that id",
            Refusal::Timer => {
                "that is a timer id, not a message: cancel it with `remind <its sender> --cancel <id>`"
            }
            Refusal::NotSender => "only the address that sent a message can change it",
            Refusal::Acked => {
                "already acked: the recipient's mailbox has acked it or a later message, so it may \
                 have been acted on. Send a new message instead"
            }
            Refusal::Withdrawn => {
                "that message was already withdrawn or replaced, so there is nothing to replace. \
                 Send a new message instead"
            }
            Refusal::OtherRecipient => "a replacement must go to the same recipient as the message it replaces",
            Refusal::NoGroup(why) => why.as_str(),
        })
    }
}

/// Where a message the sender asks about stands.
#[derive(Debug, Clone, PartialEq)]
pub enum State {
    /// Not acked, not withdrawn: still waiting for its recipient.
    Unread,
    /// The recipient's mailbox cursor has reached it.
    Acked,
    /// Withdrawn by its sender and not replaced.
    Withdrawn,
    /// Withdrawn by `replace`; `by` is the message that took its place.
    Replaced { by: String },
}

impl State {
    pub fn as_str(&self) -> &'static str {
        match self {
            State::Unread => "unread",
            State::Acked => "acked",
            State::Withdrawn => "withdrawn",
            State::Replaced { .. } => "replaced",
        }
    }
}

/// A message held until `due` (Phase 11 piece C). It becomes an ordinary message, with an id
/// minted then, when it comes due.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Timer {
    pub id: String,
    pub due: String,
    pub set_at: String,
    pub from: String,
    pub to: String,
    pub kind: String,
    pub subject: String,
    pub body: String,
    pub reply_to: String,
}

/// A timer `fire_due_checked` dropped, and why.
pub type Dropped = (Timer, String);

/// One receipt-asking message as `issue_receipts` reads it: id, sender, recipient, subject, original
/// id and group members.
type FlaggedRow = (String, String, String, String, Option<String>, Option<String>);

/// What a send with a repeat key came to (`Store::send_keyed`). Each carries a message id.
#[derive(Debug, Clone, PartialEq)]
pub enum KeyedSend {
    /// Stored now, under this id.
    Stored(String),
    /// Sent before with this key and the same content; nothing was stored.
    Repeat(String),
    /// The key belongs to this message, whose content is different; nothing was stored.
    Conflict(String),
    /// Not stored, and why: the group it is addressed to is unknown or has no members.
    Refused(String),
}

#[derive(Debug, Clone)]
pub struct NewMessage {
    pub from: String,
    pub to: String,
    pub kind: String,
    pub subject: String,
    pub body: String,
    pub reply_to: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Registration {
    pub addr: String,
    pub session_id: String,
    pub machine: String,
    pub repo: String,
    pub cwd: String,
    pub pid: i64,
    /// The client build that registered this address. Empty means "registered before versions were
    /// on the wire", which is deliberately distinguishable from any real version string.
    #[serde(default)]
    pub version: String,
}

/// Does `addr` receive a message addressed to `pattern`?
///
/// `*` matches any run of characters, so `machine-a/*` reaches every address on machine-a and `*/*.photos`
/// reaches the photos session wherever it runs.
pub fn addr_matches(pattern: &str, addr: &str) -> bool {
    fn walk(p: &[u8], s: &[u8]) -> bool {
        match p.first() {
            None => s.is_empty(),
            Some(b'*') => (0..=s.len()).any(|i| walk(&p[1..], &s[i..])),
            Some(c) => !s.is_empty() && *c == s[0] && walk(&p[1..], &s[1..]),
        }
    }
    walk(pattern.as_bytes(), addr.as_bytes())
}

/// The machine name no token may have, and no address may be on: `group/<name>` is a broadcast group
/// (docs/broadcast-groups.md), a list of members kept by the broker, never a mailbox.
pub const GROUP_MACHINE: &str = "group";

/// The address list-request notices and answers come from. Like `RECEIPT_FROM`, no client can send as it.
pub const REQUEST_FROM: &str = "broker/request";

/// Is `s` on the reserved machine `group`: a group's name, or an attempt at an address under it?
pub fn is_group_machine(s: &str) -> bool {
    s.split('/').next() == Some(GROUP_MACHINE) && (s.contains('/') || s == GROUP_MACHINE)
}

/// Does `to` name a group: `group/` and something?
pub fn is_group_address(to: &str) -> bool {
    to.strip_prefix("group/").is_some_and(|n| !n.is_empty())
}

/// Does `m` reach the mailbox name `name`?
///
/// **The one place delivery is decided.** A message to a group reaches exactly the members it was
/// sent to, as they were when it was sent, matched as patterns: its `to` is never read as an address,
/// so a mailbox that happened to carry the group's name could not receive it. Every other message
/// reaches what its `to` pattern matches.
pub fn reaches(m: &Message, name: &str) -> bool {
    match &m.group_members {
        Some(members) => members.iter().any(|p| addr_matches(p, name)),
        None => addr_matches(&m.to, name),
    }
}

/// The characters a list name, an entry or an asker's address may be made of when a requester
/// supplies them: letters, digits and `. _ - /`. No space, quote, control or shell character, and no
/// `*`, so a request can say a name only, never a pattern.
fn plain_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/')
}

/// Is `s` one `machine/name` address with plain characters, each side starting with a letter or digit?
fn is_plain_address(s: &str) -> bool {
    let Some((machine, name)) = s.split_once('/') else { return false };
    let start = |p: &str| p.chars().next().is_some_and(|c| c.is_ascii_alphanumeric());
    s.len() <= 200
        && s.chars().all(plain_name_char)
        && !name.contains('/')
        && start(machine)
        && start(name)
}

/// Does the name part of `addr` end in `.` and eight lowercase hex digits: a session address?
fn looks_like_session_address(addr: &str) -> bool {
    let name = addr.split_once('/').map_or(addr, |(_, n)| n);
    match name.rsplit_once('.') {
        Some((_, id)) => id.len() == 8 && id.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        None => false,
    }
}

/// What a list is: a group's members, or the recipients a sender may send to.
#[derive(Debug, Clone, PartialEq)]
pub enum ListKind {
    /// `group/<name>`
    Group,
    /// `send/<machine>/<name>`: the recipients the sender `<machine>/<name>` may send to.
    Send(String),
}

/// Why `list` is not a list name, or its kind.
pub fn list_kind(list: &str) -> std::result::Result<ListKind, String> {
    if let Some(name) = list.strip_prefix("group/") {
        let ok = !name.is_empty()
            && name.len() <= 100
            && name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
        return if ok {
            Ok(ListKind::Group)
        } else {
            Err(format!("`{list}` is not a group name: `group/` and letters, digits, `.`, `_` or `-`"))
        };
    }
    if let Some(sender) = list.strip_prefix("send/") {
        return if is_plain_address(sender) && !is_group_machine(sender) && !sender.starts_with("broker/") {
            Ok(ListKind::Send(sender.to_string()))
        } else {
            Err(format!("`{list}` is not a send list: `send/` and the sender's address, such as send/machine-a/repo"))
        };
    }
    Err(format!("`{list}` is not a list: a group is `group/<name>`, a send list `send/<sender address>`"))
}

/// Why `entry` cannot go on `list`, or `None`. `host`: set by the owner at the host, who may put a
/// pattern in a group; a requester's entry is a plain address only.
pub fn entry_refusal(list: &str, entry: &str, host: bool) -> Option<String> {
    let kind = match list_kind(list) {
        Ok(k) => k,
        Err(why) => return Some(why),
    };
    if entry.is_empty() || entry.len() > 200 {
        return Some("an entry is 1 to 200 characters".into());
    }
    match kind {
        ListKind::Group => {
            if host {
                if entry.chars().any(|c| c.is_whitespace() || c.is_control()) || !entry.contains('/') || entry.matches('/').count() != 1 {
                    return Some(format!("`{entry}` is not a repo address or pattern like machine-a/repo or machine-a/*"));
                }
            } else if !is_plain_address(entry) {
                return Some(format!("`{entry}` is not one plain address such as machine-a/repo"));
            }
            if is_group_machine(entry) {
                return Some("a group's members are mailboxes: a group is not one, and none is on `group/`".into());
            }
            if looks_like_session_address(entry) {
                return Some(format!(
                    "`{entry}` is a session address, new with every session: list the repo address, which every session of the repo reads"
                ));
            }
            None
        }
        ListKind::Send(_) => {
            if let Some(name) = entry.strip_prefix("group/") {
                return list_kind(&format!("group/{name}")).err().map(|_| format!("`{entry}` is not a group name"));
            }
            if entry.contains('*') {
                return Some("a send list holds exact addresses and groups, never a pattern".into());
            }
            if !is_plain_address(entry) || is_group_machine(entry) || entry.starts_with("broker/") {
                return Some(format!("`{entry}` is not one plain address such as machine-a/repo, or a group"));
            }
            None
        }
    }
}

/// One stored request to change a list (docs/broadcast-groups.md).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ListRequest {
    pub id: i64,
    pub list: String,
    /// `add` or `remove`.
    pub action: String,
    pub entry: String,
    /// The address that asked, and the machine of the token it asked with.
    pub asker: String,
    pub machine: String,
    /// The asker's own words, cleaned and cut short.
    pub reason: String,
    /// `waiting`, `approved` or `refused`.
    pub state: String,
    pub created_at: String,
    pub decided_at: Option<String>,
    /// When the asker was sent the answer, once it was.
    pub answered_at: Option<String>,
}

impl ListRequest {
    /// The text `group approve --expect` must be given: what the request says, in one line.
    pub fn expectation(&self) -> String {
        format!("{} {} {}", self.list, self.action, self.entry)
    }
}

/// One entry on a list that the operator has not been told of. Every text is safe to put in a line:
/// see `plain_name`.
#[derive(Debug, Clone, PartialEq)]
pub struct NewEntry {
    pub list: String,
    pub entry: String,
    pub added_at: String,
    /// The approved request that added it, and who asked. `None`: added at the host, with no request.
    pub request: Option<(i64, String)>,
}

/// The most characters of a stored name that a report shows.
const NAME_SHOWN: usize = 200;

/// A stored name as one word that cannot be read as anything else. The host commands check a name,
/// but a row written straight into the database was checked by nobody: everything but printable
/// ASCII, spaces included, is shown as an escape, and a long name is cut and says so.
fn plain_name(v: rusqlite::types::ValueRef) -> String {
    use rusqlite::types::ValueRef;
    let s = match v {
        ValueRef::Text(b) | ValueRef::Blob(b) => String::from_utf8_lossy(b).into_owned(),
        other => format!("{other:?}"),
    };
    let mut out = String::new();
    for (n, c) in s.chars().enumerate() {
        if n == NAME_SHOWN {
            out.push_str("...(cut)");
            break;
        }
        if c.is_ascii_graphic() && c != '\\' {
            out.push(c);
        } else {
            out.extend(c.escape_unicode());
        }
    }
    out
}

/// What storing a request came to.
#[derive(Debug, Clone, PartialEq)]
pub enum RequestOutcome {
    Stored(i64),
    /// An identical request is waiting already; this is its id.
    Duplicate(i64),
    /// Not stored, and why.
    Refused(String),
}

/// The most requests one asker may have waiting, and one machine's token.
pub const REQUESTS_PER_ASKER: i64 = 5;
pub const REQUESTS_PER_MACHINE: i64 = 15;
/// How long, and how often, a limited sender may answer one message from a mailbox not on its list.
pub const REPLY_DAYS: i64 = 7;
pub const REPLIES_PER_MESSAGE: i64 = 5;
/// The longest reason kept, in characters.
pub const REASON_MAX: usize = 300;

/// A reason as the asker's own words, safe to put in a message: control characters, line breaks
/// included, become spaces, runs of spaces one, and the length is cut.
pub fn clean_reason(r: &str) -> String {
    let flat: String = r.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    flat.split_whitespace().collect::<Vec<_>>().join(" ").chars().take(REASON_MAX).collect()
}

/// Does this string have the exact shape `mint_id` produces — `YYYYMMDDThhmmssmmm-nnnnnnnnn`?
///
/// **A cursor is compared lexicographically, so an unchecked one is not a small error.** Every real
/// id starts with a digit; almost any prose sorts above a digit, so a cursor set from a stray
/// sentence lands beyond every id that can ever be minted and `pending_for`'s `id > cursor` never
/// matches again. The mailbox is not "skipped" — it is silenced permanently, with no error and
/// nothing in any listing to show why.
///
/// Reported by a session whose id extraction matched a line of prose inside a message BODY. The
/// documented way to get an id is to parse `read` output, and bodies contain arbitrary text, so
/// every parsing mistake arrives here. Refusing costs a recoverable error; accepting costs a
/// mailbox.
/// Why `up_to` cannot be used as a cursor for `addr`, or `None` if it is a well-formed message id.
///
/// The check lives here, but the HTTP layer calls it *before* `ack` so a bad cursor is answered as
/// the client error it is. Reaching it only as a store error meant reporting a deliberate refusal
/// as HTTP 500 with rusqlite's "Invalid parameter name:" in front of it — which reads as a broker
/// fault, and invites a retry rather than a corrected call. One function so the two paths cannot
/// drift into telling the caller two different things.
pub fn cursor_refusal(addr: &str, up_to: &str) -> Option<String> {
    if is_message_id(up_to) {
        return None;
    }
    if is_timer_id(up_to) {
        return Some(format!(
            "'{up_to}' is a timer, not a message: it is not in {addr}'s mailbox until it comes due, \
             so it cannot be acked. To stop it: agent-msg-bus remind <its sender> --cancel {up_to}"
        ));
    }
    Some(format!(
        "'{up_to}' is not a message id (expected YYYYMMDDThhmmssmmm-nnnnnnnnn). Refusing to \
         move {addr}'s cursor: a cursor set from a non-id sorts above every real id and \
         would silence this mailbox permanently."
    ))
}

/// Why `since` cannot be used to filter a read, or `None` if it is a well-formed message id.
///
/// **`--since` is compared as TEXT against message ids, so a wrong shape does not fail — it matches
/// everything.** An ISO timestamp has `-` where an id has a digit, and `-` sorts below every digit,
/// so `id > since` is true for every row ever stored and the caller is handed the entire history
/// while believing they asked for a slice of it. A returning session then reads old mail as new.
///
/// Reported by a session that had been away for five days and tried to read what arrived while it
/// was gone. Refusing costs a corrected call; accepting costs a wrong answer that looks right.
pub fn since_refusal(since: &str) -> Option<String> {
    if is_message_id(since) {
        return None;
    }
    Some(format!(
        "'{since}' is not a message id (expected YYYYMMDDThhmmssmmm-nnnnnnnnn). Refusing to filter \
         by it: ids are compared as text, so a value of the wrong shape does not narrow the read — \
         a timestamp sorts below every id this store can hold and would hand back the ENTIRE \
         history while looking like a filtered one."
    ))
}

/// A held message's id: `t` and then the shape of a message id, so `ack` refuses it.
pub fn is_timer_id(s: &str) -> bool {
    s.strip_prefix('t').is_some_and(is_message_id)
}

/// `2026-11-16T15:00:00.000Z`, the shape of a message's `ts`. A due time is stored in it so that
/// "is it due" is a text comparison.
pub fn ts_of(t: time::OffsetDateTime) -> String {
    mint_at(t).1
}

pub fn is_message_id(s: &str) -> bool {
    let b = s.as_bytes();
    // 8 digits, 'T', 9 digits, '-', 9 digits.
    if b.len() != 28 || b[8] != b'T' || b[18] != b'-' {
        return false;
    }
    b.iter().enumerate().all(|(i, c)| i == 8 || i == 18 || c.is_ascii_digit())
}

/// The id and timestamp for a message sent at `now`: never at or below `newest`, the newest id
/// already stored.
///
/// A cursor means "everything above this id", so an id minted below one a reader has acked is
/// never unread for that reader, and nothing reports it. The clock alone cannot promise order: a
/// time-sync correction can step it back, and the counter starts again at 0 on every restart.
/// Behind the newest id, the new one keeps that id's time and counts on from its counter, so it
/// sorts directly above it. `ts` stays the real time of sending.
///
/// The counter has nine digits. Running past them would need a billion messages minted while the
/// clock stays behind one id, which no clock correction comes near.
pub(crate) fn mint_after(newest: Option<&str>, now: time::OffsetDateTime) -> (String, String) {
    let (id, ts) = mint_at(now);
    match newest {
        Some(n) if is_message_id(n) && id.as_str() <= n => {
            // `YYYYMMDDTHHMMSSmmm-` is the first 19 bytes, and the counter the last 9.
            let (time_part, counter) = n.split_at(19);
            let next = counter.parse::<u64>().unwrap_or(0) + 1;
            (format!("{time_part}{next:09}"), ts)
        }
        _ => (id, ts),
    }
}

fn mint_id() -> (String, String) {
    mint_at(time::OffsetDateTime::now_utc())
}

/// `<compact utc>-<counter>`, so ids sort lexicographically **and** chronologically, and cursors can
/// be plain string comparisons. The counter breaks ties inside one millisecond; it is process-wide,
/// which is sound because the broker is the only writer. The PRIMARY KEY is the backstop: a
/// collision would fail the insert loudly rather than overwrite a message silently.
fn mint_at(now: time::OffsetDateTime) -> (String, String) {
    let id = format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}{:03}-{:09}",
        now.year(),
        now.month() as u8,
        now.day(),
        now.hour(),
        now.minute(),
        now.second(),
        now.millisecond(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    );
    let ts = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        now.year(),
        now.month() as u8,
        now.day(),
        now.hour(),
        now.minute(),
        now.second(),
        now.millisecond()
    );
    (id, ts)
}

pub struct Store {
    conn: Connection,
}

fn timer_row(r: &rusqlite::Row) -> rusqlite::Result<Timer> {
    Ok(Timer {
        id: r.get(0)?,
        due: r.get(1)?,
        set_at: r.get(2)?,
        from: r.get(3)?,
        to: r.get(4)?,
        kind: r.get(5)?,
        subject: r.get(6)?,
        body: r.get(7)?,
        reply_to: r.get(8)?,
    })
}

impl Store {
    /// The connection, for a test that counts the statements a request runs or breaks a row.
    #[cfg(test)]
    pub(crate) fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    pub fn open(path: &str) -> Result<Store> {
        let conn = Connection::open(path)?;
        // WAL so readers never block the writer. busy_timeout turns lock contention into a short
        // wait instead of an error - the old bus needed a hand-rolled retry loop for this, and the
        // retry was written as `catch [IO.IOException]`, which PowerShell never matched, so it
        // never fired.
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA busy_timeout=5000;
             PRAGMA synchronous=NORMAL;
             CREATE TABLE IF NOT EXISTS messages(
               id TEXT PRIMARY KEY,
               ts TEXT NOT NULL,
               sender TEXT NOT NULL,
               recipient TEXT NOT NULL,
               kind TEXT NOT NULL,
               subject TEXT NOT NULL,
               body TEXT NOT NULL,
               reply_to TEXT NOT NULL DEFAULT ''
             );
             CREATE TABLE IF NOT EXISTS cursors(
               addr TEXT PRIMARY KEY,
               up_to TEXT NOT NULL
             );
             -- An address that also receives mail sent to `alias`. This is how a mailbox migrates
             -- without rewriting history: the stored `to` field is never touched, so what was
             -- actually sent stays true, and delivery resolves the alias at read time.
             CREATE TABLE IF NOT EXISTS aliases(
               alias TEXT PRIMARY KEY,
               target TEXT NOT NULL,
               created_at TEXT NOT NULL
             );
             -- Messages held until a time (Phase 11 piece C). A held message is NOT in `messages`:
             -- its id there is minted when it comes due, because a cursor means 'everything up to
             -- this id' and an id minted when the timer was set would be acked away by any later
             -- message the recipient handled first.
             CREATE TABLE IF NOT EXISTS timers(
               id TEXT PRIMARY KEY,
               due TEXT NOT NULL,
               set_at TEXT NOT NULL,
               sender TEXT NOT NULL,
               recipient TEXT NOT NULL,
               kind TEXT NOT NULL,
               subject TEXT NOT NULL,
               body TEXT NOT NULL,
               reply_to TEXT NOT NULL DEFAULT ''
             );
             CREATE INDEX IF NOT EXISTS timers_due ON timers(due);
             CREATE TABLE IF NOT EXISTS registry(
               addr TEXT PRIMARY KEY,
               session_id TEXT NOT NULL,
               machine TEXT NOT NULL,
               repo TEXT NOT NULL,
               cwd TEXT NOT NULL,
               pid INTEGER NOT NULL,
               registered_at TEXT NOT NULL
             );",
        )?;

        // `provisional` separates "this address exists and can receive" from "this address has ever
        // joined the bus". It was introduced when every session minted its own address and most never
        // subscribed, so a registered-but-unsubscribed row was churn and the sweeper expired it.
        //
        // That premise is gone. Addresses are repo-scoped, and since 0.4.18 sessions poll rather
        // than subscribe, so "never subscribed" describes a working mailbox. `register` therefore
        // writes a joined row (see its doc). A provisional row now comes only from `ensure_registered`
        // (a subscribe with no registration, promoted straight after), or from an older broker. The
        // sweeper still expires those.
        //
        // Added by ALTER rather than in the CREATE so existing databases migrate in place. Existing
        // rows default to provisional and self-correct: anything that subscribes is promoted at once,
        // and anything that never does was never real.
        let has_col: bool = conn
            .prepare("SELECT 1 FROM pragma_table_info('registry') WHERE name = 'provisional'")?
            .exists([])?;
        if !has_col {
            conn.execute_batch(
                "ALTER TABLE registry ADD COLUMN provisional INTEGER NOT NULL DEFAULT 1;",
            )?;
        }

        // The client build each address last registered with. Same ALTER-in-place pattern, and the
        // default matters: an existing row means an address that registered before versions were on
        // the wire, which is not the same as one that reported an empty string. '' reads as
        // "unknown" everywhere it is displayed, and that is the honest answer for those rows.
        let has_version: bool = conn
            .prepare("SELECT 1 FROM pragma_table_info('registry') WHERE name = 'version'")?
            .exists([])?;
        if !has_version {
            conn.execute_batch("ALTER TABLE registry ADD COLUMN version TEXT NOT NULL DEFAULT '';")?;
        }

        // What a sender can still do to a message nobody has acked. All four are added by ALTER,
        // guarded by `pragma_table_info`, so an existing database upgrades in place and a row from
        // before them reads as it always did: not withdrawn, not a replacement, no receipt asked.
        for (col, ddl) in [
            ("withdrawn_at", "ALTER TABLE messages ADD COLUMN withdrawn_at TEXT;"),
            ("replaces", "ALTER TABLE messages ADD COLUMN replaces TEXT;"),
            ("receipt", "ALTER TABLE messages ADD COLUMN receipt INTEGER NOT NULL DEFAULT 0;"),
            ("receipted_at", "ALTER TABLE messages ADD COLUMN receipted_at TEXT;"),
            // The address whose key verified the request (docs/signed-senders.md). NULL for every
            // message from before signing and for any that was not signed.
            ("signed_by", "ALTER TABLE messages ADD COLUMN signed_by TEXT;"),
            // A copy made when a gone session's mail was drained into its repo mailbox: where it was
            // addressed (`drained_from`), the id it had there (`original_id`), and the session that
            // first acked past it (`handled_by`, `handled_at`). NULL on every other message.
            ("drained_from", "ALTER TABLE messages ADD COLUMN drained_from TEXT;"),
            ("original_id", "ALTER TABLE messages ADD COLUMN original_id TEXT;"),
            ("handled_by", "ALTER TABLE messages ADD COLUMN handled_by TEXT;"),
            ("handled_at", "ALTER TABLE messages ADD COLUMN handled_at TEXT;"),
            // The sender's own key for this send (`send_keyed`), so a repeat is recognised. NULL on a
            // message sent without one, and always on a drained copy.
            ("send_key", "ALTER TABLE messages ADD COLUMN send_key TEXT;"),
            // For a message sent to a group: its members when it was sent, one per line. NULL on
            // every other message, and on a message from before groups.
            ("group_members", "ALTER TABLE messages ADD COLUMN group_members TEXT;"),
            // 1 on a message its sender addressed to its own address (`is_self_send`), set when it
            // is stored. NULL on every other message, and on every message stored by a build from
            // before these were delivered, so an upgrade does not turn old ones up as unread.
            ("to_self", "ALTER TABLE messages ADD COLUMN to_self INTEGER;"),
        ] {
            let has: bool = conn
                .prepare("SELECT 1 FROM pragma_table_info('messages') WHERE name = ?1")?
                .exists([col])?;
            if !has {
                conn.execute_batch(ddl)?;
            }
        }
        // A held timer remembers whether its setting request was verified, so the message it becomes
        // carries the mark. Same guarded ALTER.
        let timer_has: bool = conn
            .prepare("SELECT 1 FROM pragma_table_info('timers') WHERE name = 'signed_by'")?
            .exists([])?;
        if !timer_has {
            conn.execute_batch("ALTER TABLE timers ADD COLUMN signed_by TEXT;")?;
        }
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS messages_replaces ON messages(replaces) WHERE replaces IS NOT NULL;
             CREATE UNIQUE INDEX IF NOT EXISTS messages_send_key ON messages(sender, send_key) WHERE send_key IS NOT NULL;
             CREATE INDEX IF NOT EXISTS messages_original ON messages(original_id) WHERE original_id IS NOT NULL;
             CREATE INDEX IF NOT EXISTS messages_drained_from ON messages(drained_from) WHERE drained_from IS NOT NULL;
             -- A session address that subscribed as a member of a repo mailbox, and so may drain into
             -- it (docs/session-mailboxes.md). `disconnected_at` is wall-clock UTC, in `ts_of` form:
             -- when its last socket went, NULL while it has one. `drained_at` is set while it is drained
             -- (its alias to the repo is in `aliases`). `noticed_to` is the newest copy a `drained`
             -- notice has already listed. A pinned or repo address never has a row.
             CREATE TABLE IF NOT EXISTS drainable(
               addr TEXT PRIMARY KEY,
               repo TEXT NOT NULL,
               disconnected_at TEXT,
               drained_at TEXT,
               noticed_to TEXT NOT NULL DEFAULT ''
             );
             -- Broadcast groups and send lists (docs/broadcast-groups.md): one entry per row, under the
             -- list's name, `group/<name>` or `send/<sender address>`. Read at every send, never kept in
             -- memory, so a change made at the host holds at once.
             CREATE TABLE IF NOT EXISTS list_entries(
               list TEXT NOT NULL,
               entry TEXT NOT NULL,
               added_at TEXT NOT NULL,
               PRIMARY KEY(list, entry)
             );
             -- A session's request to add or remove an entry. It changes nothing until it is approved.
             CREATE TABLE IF NOT EXISTS list_requests(
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               list TEXT NOT NULL,
               action TEXT NOT NULL,
               entry TEXT NOT NULL,
               asker TEXT NOT NULL,
               machine TEXT NOT NULL,
               reason TEXT NOT NULL,
               state TEXT NOT NULL DEFAULT 'waiting',
               created_at TEXT NOT NULL,
               decided_at TEXT,
               answered_at TEXT
             );
             -- Entries the operator has been told of. `added_at` is part of the key, so an entry taken
             -- off and put back is told again.
             CREATE TABLE IF NOT EXISTS list_reported(
               list TEXT NOT NULL,
               entry TEXT NOT NULL,
               added_at TEXT NOT NULL,
               PRIMARY KEY(list, entry, added_at)
             );",
        )?;
        Ok(Store { conn })
    }

    /// Make sure an address exists in the registry, without disturbing it if it already does.
    ///
    /// **Subscribing is the strongest claim there is to an address**, and until now the subscribe
    /// path could not act on it: it called `promote`, an UPDATE, which does nothing when there is no
    /// row. An address that subscribed without registering therefore had no registry row and — the
    /// part that actually hurts — no cursor, so `pending_for` read the empty string and replayed
    /// every historical message the address matched.
    ///
    /// That stayed rare only because every address came from the SessionStart hook. It becomes the
    /// common path the moment a client can bind a name nobody registered, which is exactly what the
    /// fallback address does.
    ///
    /// Deliberately NOT `register`: that upserts every field, so calling it here with the blank
    /// metadata the subscribe path has would erase the repo and cwd of any address that reconnects
    /// — which is every address, on every reconnect.
    pub fn ensure_registered(&self, addr: &str, machine: &str) -> Result<()> {
        let (_, ts) = mint_id();
        self.conn.execute(
            "INSERT OR IGNORE INTO registry
               (addr, session_id, machine, repo, cwd, pid, registered_at, provisional)
             VALUES (?1, '', ?2, '', '', 0, ?3, 1)",
            params![addr, machine, ts],
        )?;
        let head: String = self
            .conn
            .query_row("SELECT COALESCE(MAX(id), '') FROM messages", [], |r| r.get(0))?;
        // OR IGNORE again: a returning address keeps the reading position that makes its unread mail
        // survive a crash. Only a genuinely new one starts at the head.
        self.conn.execute(
            "INSERT OR IGNORE INTO cursors(addr, up_to) VALUES (?1, ?2)",
            params![addr, head],
        )?;
        Ok(())
    }

    /// Mark an address as having genuinely joined the bus. Called when a subscription is accepted.
    pub fn promote(&self, addr: &str) -> Result<()> {
        self.conn
            .execute("UPDATE registry SET provisional = 0 WHERE addr = ?1", params![addr])?;
        Ok(())
    }

    /// Claim an address. A **new** address starts its cursor at the current head, so it does not
    /// receive history; a **returning** address keeps its existing cursor, so a session that
    /// crashed still gets the mail it never read.
    ///
    /// **Registering is joining.** It used to insert a provisional row that only a subscription
    /// promoted. Since sessions stopped subscribing by default (0.4.18), nothing promoted it, and the
    /// sweeper forgot every quiet repo mailbox about six hours after its session started, while
    /// the session's banner still said it was registered. Under the polling model a registration
    /// is the only claim a session makes on its address, so it is the one that has to count.
    ///
    /// It also promotes on conflict, because rows already written provisional by an older broker
    /// are repaired only by the next registration. It never demotes.
    pub fn register(&self, reg: &Registration) -> Result<()> {
        let (_, ts) = mint_id();
        self.conn.execute(
            "INSERT INTO registry
               (addr, session_id, machine, repo, cwd, pid, registered_at, provisional, version)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, ?8)
             ON CONFLICT(addr) DO UPDATE SET
               session_id = ?2, machine = ?3, repo = ?4, cwd = ?5, pid = ?6, registered_at = ?7,
               provisional = 0, version = ?8",
            params![
                reg.addr,
                reg.session_id,
                reg.machine,
                reg.repo,
                reg.cwd,
                reg.pid,
                ts,
                reg.version
            ],
        )?;
        let head: String = self
            .conn
            .query_row("SELECT COALESCE(MAX(id), '') FROM messages", [], |r| r.get(0))?;
        // OR IGNORE is what distinguishes "new" from "merely disconnected": a returning address
        // keeps whatever cursor it had, so its unread mail survives.
        self.conn.execute(
            "INSERT OR IGNORE INTO cursors(addr, up_to) VALUES (?1, ?2)",
            params![reg.addr, head],
        )?;
        Ok(())
    }

    // ---- draining a gone session's mail into its repo mailbox (docs/session-mailboxes.md) ------
    //
    // Which addresses may drain is decided at subscribe time and kept in `drainable`: a session
    // address (`is_session_address_of`) that subscribed as a member of its repo mailbox. A pinned or
    // repo address never gets a row, so nothing here can reach it. The clock is a wall-clock time in
    // the same row, so a broker restart keeps it.

    /// A socket subscribed as `addr`. Makes `addr` drainable to `member_of` when it is that repo's
    /// session address, and in every case stops its clock: it is connected.
    ///
    /// An address that subscribes with no `member_of`, or with a name that is not a session
    /// address, is not drainable, and any row it had is dropped: a client that stopped saying it
    /// belongs to a repo has said it no longer wants this.
    pub fn note_subscription(&self, addr: &str, member_of: Option<&str>) -> Result<()> {
        match member_of.filter(|repo| is_session_address_of(addr, repo)) {
            Some(repo) => {
                self.conn.execute(
                    "INSERT INTO drainable(addr, repo, disconnected_at) VALUES (?1, ?2, NULL)
                     ON CONFLICT(addr) DO UPDATE SET repo = ?2, disconnected_at = NULL",
                    params![addr, repo],
                )?;
            }
            None => {
                self.conn.execute("DELETE FROM drainable WHERE addr = ?1 AND drained_at IS NULL", params![addr])?;
            }
        }
        Ok(())
    }

    /// `addr` did something at `now` with no socket held: registered, read or acked. The clock of a
    /// session address that only polls runs from its last such act, so the stamp is moved to `now`.
    ///
    /// With `repo` (a registration that named it), `addr` becomes drainable to it if it is that
    /// repo's session address, so a session that never subscribes still drains. Without it, only an
    /// address that is already drainable is touched, and a drained one is left alone (it takes its
    /// name back on return, not on a read). The caller does not call this for an address with a live
    /// socket: that holds it open.
    pub fn note_activity(&self, addr: &str, repo: Option<&str>, now: time::OffsetDateTime) -> Result<()> {
        let at = ts_of(now);
        match repo.filter(|r| is_session_address_of(addr, r)) {
            Some(repo) => {
                self.conn.execute(
                    "INSERT INTO drainable(addr, repo, disconnected_at) VALUES (?1, ?2, ?3)
                     ON CONFLICT(addr) DO UPDATE SET repo = ?2, disconnected_at = ?3
                       WHERE drained_at IS NULL",
                    params![addr, repo, at],
                )?;
            }
            None => {
                self.conn.execute(
                    "UPDATE drainable SET disconnected_at = ?2 WHERE addr = ?1 AND drained_at IS NULL",
                    params![addr, at],
                )?;
            }
        }
        Ok(())
    }

    /// The last socket of `addr` went at `now` (wall clock). Starts its clock.
    pub fn note_disconnect(&self, addr: &str, now: time::OffsetDateTime) -> Result<()> {
        self.conn.execute(
            "UPDATE drainable SET disconnected_at = ?2 WHERE addr = ?1 AND drained_at IS NULL",
            params![addr, ts_of(now)],
        )?;
        Ok(())
    }

    /// Start the clock of every drainable address that has none and no socket (`is_live`), at `now`.
    ///
    /// A socket that was live when the broker died never released, so its row says it is still
    /// connected. The clock starts when the broker next looks, which is never earlier than the
    /// truth, and an existing stamp is never touched. Returns how many it stamped.
    pub fn stamp_unstamped(&self, now: time::OffsetDateTime, is_live: &dyn Fn(&str) -> bool) -> Result<usize> {
        let addrs: Vec<String> = {
            let mut stmt = self
                .conn
                .prepare("SELECT addr FROM drainable WHERE disconnected_at IS NULL AND drained_at IS NULL ORDER BY addr")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            rows.collect::<Result<_>>()?
        };
        let mut n = 0;
        for a in addrs {
            if is_live(&a) {
                continue;
            }
            self.conn.execute(
                "UPDATE drainable SET disconnected_at = ?2 WHERE addr = ?1 AND disconnected_at IS NULL",
                params![a, ts_of(now)],
            )?;
            n += 1;
        }
        Ok(n)
    }

    /// Drainable addresses, not yet drained, whose last socket went at or before `cutoff_ts` (a
    /// `ts_of` time: now less the grace). The caller checks they still have no socket.
    pub fn drain_due(&self, cutoff_ts: &str) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT addr FROM drainable
              WHERE drained_at IS NULL AND disconnected_at IS NOT NULL AND disconnected_at <= ?1
              ORDER BY addr",
        )?;
        let rows = stmt.query_map(params![cutoff_ts], |r| r.get::<_, String>(0))?;
        rows.collect()
    }

    /// When the last socket of a drainable address went, or `None`: not drainable, or it has one.
    pub fn disconnected_at(&self, addr: &str) -> Result<Option<String>> {
        let found: Option<Option<String>> = self
            .conn
            .query_row("SELECT disconnected_at FROM drainable WHERE addr = ?1", params![addr], |r| r.get(0))
            .ok();
        Ok(found.flatten())
    }

    pub fn is_drainable(&self, addr: &str) -> Result<bool> {
        Ok(self.conn.query_row("SELECT 1 FROM drainable WHERE addr = ?1", params![addr], |_| Ok(true)).unwrap_or(false))
    }

    /// Is `addr` drained now: its mail goes to its repo mailbox until it returns?
    pub fn is_drained(&self, addr: &str) -> Result<bool> {
        Ok(self
            .conn
            .query_row("SELECT 1 FROM drainable WHERE addr = ?1 AND drained_at IS NOT NULL", params![addr], |_| Ok(true))
            .unwrap_or(false))
    }

    /// Drain `addr`: in one transaction, re-file each unread message as a new message to its repo
    /// mailbox, move the session's cursor past them, and alias the session address to the repo.
    /// Returns the copies, already stored, for the caller to push.
    ///
    /// **Not `migrate`.** `migrate` writes the successor's cursor as the older of the two, and a
    /// session's cursor is usually behind the repo's, so it would move the repo cursor back and
    /// replay the repo mailbox's whole acked history. Here the repo cursor is never written: the
    /// copies get new ids, which sort above it, so they are unread there and nothing else is.
    ///
    /// A copy keeps the original's sender, kind, subject, body, reply_to, ts and `signed_by` (the
    /// signature was verified when the original was stored, and the broker made the copy), and
    /// gains `drained_from` and `original_id`. A withdrawn message is not drained. A message
    /// addressed to a pattern the repo mailbox already receives is not copied, since the repo has it:
    /// copying would hand it two. The session's cursor still moves past it.
    ///
    /// Nothing happens for an address that is not drainable, is drained already, or is an alias of
    /// something (a pin migrated by hand): an empty list, and nothing written.
    pub fn drain_session(&self, addr: &str, now: time::OffsetDateTime) -> Result<Vec<Message>> {
        let tx = self.write_tx()?;
        let repo: Option<String> = self
            .conn
            .query_row("SELECT repo FROM drainable WHERE addr = ?1 AND drained_at IS NULL", params![addr], |r| r.get(0))
            .ok();
        let Some(repo) = repo else { return Ok(Vec::new()) };
        if self.mailbox_of(addr)? != addr {
            return Ok(Vec::new());
        }
        // The repo mailbox needs a cursor, or `pending_for` reads it as the beginning of time and
        // the whole history it matches is unread there.
        self.ensure_registered(&repo, repo.split('/').next().unwrap_or_default())?;
        let repo_owner = self.mailbox_of(&repo)?;
        let repo_names = self.names_for(&repo_owner)?;
        let pending = self.pending_for(addr)?;
        let at = ts_of(now);
        let mut new_ids = Vec::new();
        for m in &pending {
            if repo_names.iter().any(|n| reaches(m, n)) {
                continue;
            }
            let id = self.refile(m, &repo, addr, now)?;
            new_ids.push(id);
        }
        if let Some(last) = pending.last() {
            self.conn.execute(
                "INSERT INTO cursors(addr, up_to) VALUES (?1, ?2)
                 ON CONFLICT(addr) DO UPDATE SET up_to = ?2 WHERE ?2 > cursors.up_to",
                params![addr, last.id],
            )?;
        }
        self.conn.execute(
            "INSERT OR REPLACE INTO aliases(alias, target, created_at) VALUES (?1, ?2, ?3)",
            params![addr, repo, at],
        )?;
        self.conn.execute("UPDATE drainable SET drained_at = ?2 WHERE addr = ?1", params![addr, at])?;
        tx.commit()?;
        new_ids.iter().filter_map(|id| self.by_id(id).transpose()).collect()
    }

    /// Store a copy of `m` in the repo mailbox: a new id, so it is unread there, with `m`'s sender,
    /// kind, subject, body, reply_to, ts and `signed_by`, and `drained_from` and `original_id`.
    ///
    /// A receipt request travels with it, unless the original was receipted already, so the copy's
    /// ack makes the sender's receipt (which names the original id, see `issue_receipts`) once.
    fn refile(&self, m: &Message, repo: &str, from_addr: &str, now: time::OffsetDateTime) -> Result<String> {
        let newest: Option<String> = self.conn.query_row("SELECT MAX(id) FROM messages", [], |r| r.get(0))?;
        let (id, _) = mint_after(newest.as_deref(), now);
        let asked: bool = self.conn.query_row(
            "SELECT receipt = 1 AND receipted_at IS NULL FROM messages WHERE id = ?1",
            params![m.id],
            |r| r.get(0),
        )?;
        self.conn.execute(
            "INSERT INTO messages(id, ts, sender, recipient, kind, subject, body, reply_to, signed_by, drained_from, original_id, receipt)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![id, m.ts, m.from, repo, m.kind, m.subject, m.body, m.reply_to, m.signed_by, from_addr, m.id, asked],
        )?;
        Ok(id)
    }

    /// A session subscribed as `addr`. If it was drained, it takes its name back: the alias goes,
    /// and if anything was drained since the last notice, one `drained` notice is stored for it.
    ///
    /// The copies stay in the repo mailbox (D67 (a)). The notice is an ordinary stored message from
    /// `broker/drain`, so it survives a restart and is acked like any message. One line per copy:
    ///
    /// ```text
    /// drained <n> message(s) from <session> to <repo> at <time drained>
    /// <original id> -> <copy id> | from <sender> | kind <kind> | subject: <subject> | <state>
    /// ```
    ///
    /// where `<state>` is `unread`, `handled by <session> at <time>`, `acked, handler not recorded`
    /// (an ack that named nobody) or `withdrawn by its sender`. No bodies. Returns the notice, or
    /// `None` when the address was not drained or had nothing unread to drain.
    ///
    /// The caller does the take-back before it replays the session's backlog, so the replay is what
    /// delivers the notice and the alias is gone by then.
    pub fn take_back(&self, addr: &str, now: time::OffsetDateTime) -> Result<Option<Message>> {
        let tx = self.write_tx()?;
        let row: Option<(String, Option<String>, String)> = self
            .conn
            .query_row("SELECT repo, drained_at, noticed_to FROM drainable WHERE addr = ?1", params![addr], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .ok();
        let Some((repo, Some(drained_at), noticed_to)) = row else { return Ok(None) };
        // Mail sent to the dead name while it was drained belongs to the repo from the moment it was
        // stored (D67 (a)), but once the alias goes the repo no longer answers to that name, so what
        // the repo has not acked is copied now, like drained mail, and what it has acked stays where
        // it is and is only reported. The session's cursor passes both: it is not its mail again.
        let repo_cursor = self.cursor_of(&self.mailbox_of(&repo)?)?;
        let late: Vec<Message> = {
            let mut stmt = self.conn.prepare(&format!(
                "SELECT {MESSAGE_COLS} FROM messages
                  WHERE recipient = ?1 AND id > ?2 AND withdrawn_at IS NULL AND drained_from IS NULL
                    AND id NOT IN (SELECT original_id FROM messages WHERE original_id IS NOT NULL)
                  ORDER BY id ASC"
            ))?;
            let rows = stmt.query_map(params![addr, self.cursor_of(addr)?], message_row)?;
            rows.collect::<Result<_>>()?
        };
        let mut kept: Vec<Message> = Vec::new();
        for m in &late {
            if m.id.as_str() > repo_cursor.as_str() {
                self.refile(m, &repo, addr, now)?;
            } else {
                kept.push(self.by_id(&m.id)?.unwrap_or_else(|| m.clone()));
            }
        }
        if let Some(last) = late.last() {
            self.conn.execute(
                "INSERT INTO cursors(addr, up_to) VALUES (?1, ?2)
                 ON CONFLICT(addr) DO UPDATE SET up_to = ?2 WHERE ?2 > cursors.up_to",
                params![addr, last.id],
            )?;
        }
        self.conn.execute("DELETE FROM aliases WHERE alias = ?1 AND target = ?2", params![addr, repo])?;
        let copies: Vec<Message> = {
            let mut stmt = self.conn.prepare(&format!(
                "SELECT {MESSAGE_COLS} FROM messages WHERE drained_from = ?1 AND id > ?2 ORDER BY id ASC"
            ))?;
            let rows = stmt.query_map(params![addr, noticed_to], message_row)?;
            rows.collect::<Result<_>>()?
        };
        // The clock is for a session that is gone; this one is back.
        self.conn.execute(
            "UPDATE drainable SET drained_at = NULL, disconnected_at = NULL, noticed_to = ?2 WHERE addr = ?1",
            params![addr, copies.last().map(|c| c.id.clone()).unwrap_or(noticed_to)],
        )?;
        if copies.is_empty() && kept.is_empty() {
            tx.commit()?;
            return Ok(None);
        }
        let one_line = |s: &str| s.replace(['\r', '\n'], " ");
        let total = copies.len() + kept.len();
        let mut body = format!("drained {total} message(s) from {addr} to {repo} at {drained_at}\n");
        for c in copies.iter().chain(kept.iter()) {
            let state = if c.withdrawn_at.is_some() {
                "withdrawn by its sender".to_string()
            } else if let Some(by) = &c.handled_by {
                format!("handled by {by} at {}", c.handled_at.as_deref().unwrap_or("an unrecorded time"))
            } else if c.id.as_str() <= repo_cursor.as_str() {
                "acked, handler not recorded".to_string()
            } else {
                "unread".to_string()
            };
            // Mail the repo acked while the name was drained has no copy: it stays where it is.
            let (original, copy) = match &c.original_id {
                Some(o) => (o.as_str(), c.id.as_str()),
                None => (c.id.as_str(), "(kept in place)"),
            };
            body.push_str(&format!(
                "{original} -> {copy} | from {} | kind {} | subject: {} | {state}\n",
                c.from,
                c.kind,
                one_line(&c.subject),
            ));
        }
        let id = self.insert(
            &NewMessage {
                from: DRAIN_FROM.into(),
                to: addr.into(),
                kind: DRAIN_KIND.into(),
                subject: format!("drained: {total} message(s) moved to {repo}"),
                body,
                reply_to: String::new(),
            },
            false,
            None,
            None,
        )?;
        tx.commit()?;
        self.by_id(&id)
    }

    /// Every copy the broker made when it drained `addr`'s mail, acked or not, oldest first, the
    /// newest `limit` of them. Reads the stored log, so it does not move a cursor.
    pub fn drained_copies(&self, addr: &str, limit: usize) -> Result<Vec<Message>> {
        let mut stmt = self
            .conn
            .prepare(&format!("SELECT {MESSAGE_COLS} FROM messages WHERE drained_from = ?1 ORDER BY id ASC"))?;
        let rows = stmt.query_map(params![addr], message_row)?;
        let mut out: Vec<Message> = rows.collect::<Result<_>>()?;
        if out.len() > limit {
            out = out.split_off(out.len() - limit);
        }
        Ok(out)
    }

    pub fn send(&self, m: &NewMessage) -> Result<String> {
        self.insert(m, false, None, None)
    }

    /// `send`, with the address whose key verified the request (or `None`), and optionally a
    /// receipt request. Only the broker's route handlers call this with `Some`.
    pub fn send_signed(&self, m: &NewMessage, receipt: bool, signed_by: Option<&str>) -> Result<String> {
        let tx = self.write_tx()?;
        let id = self.insert(m, receipt, None, signed_by)?;
        tx.commit()?;
        Ok(id)
    }

    /// `send_signed`, with a key the sender chose for this one send. Keys are the sender's own: two
    /// senders may use the same one.
    ///
    /// The first send with a key stores the message. A later one with the same content stores nothing
    /// and is answered with the first one's id, whatever has become of that message since (acked,
    /// withdrawn, replaced or drained), so a sender that does not know whether its send arrived can
    /// send it again. The same key with other content is a conflict: one of the two sends is a
    /// mistake, and only the sender can tell which. A key lives as long as its message's row.
    pub fn send_keyed(
        &self,
        m: &NewMessage,
        receipt: bool,
        signed_by: Option<&str>,
        key: &str,
    ) -> Result<KeyedSend> {
        let tx = self.write_tx()?;
        let first: Option<(String, bool)> = self
            .conn
            .query_row(
                "SELECT id, recipient = ?3 AND kind = ?4 AND subject = ?5 AND body = ?6 AND reply_to = ?7
                          AND receipt = ?8
                   FROM messages WHERE sender = ?1 AND send_key = ?2",
                params![m.from, key, m.to, m.kind, m.subject, m.body, m.reply_to, receipt],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        match first {
            Some((id, true)) => return Ok(KeyedSend::Repeat(id)),
            Some((id, false)) => return Ok(KeyedSend::Conflict(id)),
            None => {}
        }
        if let Some(why) = self.group_refusal(&m.to)? {
            return Ok(KeyedSend::Refused(why));
        }
        let id = self.insert(m, receipt, None, signed_by)?;
        self.conn.execute("UPDATE messages SET send_key = ?2 WHERE id = ?1", params![id, key])?;
        tx.commit()?;
        Ok(KeyedSend::Stored(id))
    }

    /// `send`, asking for a receipt: when the recipient's ack first passes this message the broker
    /// sends the sender one message of kind `receipt`.
    pub fn send_receipted(&self, m: &NewMessage) -> Result<String> {
        self.insert(m, true, None, None)
    }

    fn insert(
        &self,
        m: &NewMessage,
        receipt: bool,
        replaces: Option<&str>,
        signed_by: Option<&str>,
    ) -> Result<String> {
        // Read from the table, not kept in memory, so it holds across a restart. `id` is the
        // primary key, so this is one index lookup.
        let newest: Option<String> =
            self.conn.query_row("SELECT MAX(id) FROM messages", [], |r| r.get(0))?;
        let (id, ts) = mint_after(newest.as_deref(), time::OffsetDateTime::now_utc());
        // A message to a group keeps the members as they are now (docs/broadcast-groups.md). Read
        // here, from the table, in the same transaction as the insert.
        let members = if is_group_address(&m.to) {
            let list = self.list_entries(&m.to)?;
            if list.is_empty() {
                return Err(rusqlite::Error::InvalidParameterName(group_refusal_text(&m.to)));
            }
            Some(list.join("\n"))
        } else {
            None
        };
        self.conn.execute(
            "INSERT INTO messages(id, ts, sender, recipient, kind, subject, body, reply_to, receipt, replaces, signed_by, group_members, to_self)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![id, ts, m.from, m.to, m.kind, m.subject, m.body, m.reply_to, receipt, replaces, signed_by, members, is_self_send(&m.from, &m.to).then_some(1)],
        )?;
        Ok(id)
    }

    /// The reading position of a mailbox (its owner, not an alias): "" before it has one.
    pub fn cursor_of(&self, owner: &str) -> Result<String> {
        let found: Option<String> = self
            .conn
            .query_row("SELECT up_to FROM cursors WHERE addr = ?1", params![owner], |r| r.get(0))
            .ok();
        Ok(found.unwrap_or_default())
    }

    /// Has a mailbox that `recipient` reaches acked message `id`, or one after it?
    ///
    /// A named recipient has one mailbox (an alias resolves to it), so its cursor decides. A
    /// pattern reaches many, and once any of them has acked the message somebody may have acted on
    /// it, so any one cursor at or past `id` counts. A cursor that was set past a message without
    /// an ack, as a new address's is, still counts: it is the same cursor `pending_for` uses.
    fn is_acked(&self, recipient: &str, members: Option<&[String]>, id: &str) -> Result<bool> {
        // A group reaches its members as patterns, whatever its own name looks like.
        if let Some(members) = members {
            let mut stmt = self.conn.prepare("SELECT addr FROM cursors WHERE up_to >= ?1")?;
            let owners = stmt.query_map(params![id], |r| r.get::<_, String>(0))?;
            for owner in owners {
                let names = self.names_for(&owner?)?;
                if names.iter().any(|n| members.iter().any(|p| addr_matches(p, n))) {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        if !recipient.contains('*') {
            let owner = self.mailbox_of(recipient)?;
            return Ok(self.cursor_of(&owner)?.as_str() >= id);
        }
        let mut stmt = self.conn.prepare("SELECT addr FROM cursors WHERE up_to >= ?1")?;
        let owners = stmt.query_map(params![id], |r| r.get::<_, String>(0))?;
        for owner in owners {
            let names = self.names_for(&owner?)?;
            if names.iter().any(|n| addr_matches(recipient, n)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The sender and recipient of message `id`, if `from` sent it. The checks every change a
    /// sender makes starts with, in the order a caller can act on them.
    fn row_sent_by(&self, id: &str, from: &str) -> Result<std::result::Result<SentRow, Refusal>> {
        if is_timer_id(id) {
            return Ok(Err(Refusal::Timer));
        }
        let found = self.conn.query_row(
            "SELECT sender, recipient, withdrawn_at, group_members FROM messages WHERE id = ?1",
            params![id],
            |r| {
                Ok(SentRow {
                    sender: r.get(0)?,
                    recipient: r.get(1)?,
                    withdrawn: r.get::<_, Option<String>>(2)?.is_some(),
                    acting_id: String::new(),
                    acked_in: String::new(),
                    acked_members: r.get::<_, Option<String>>(3)?.map(|s| s.split('\n').map(str::to_string).collect()),
                })
            },
        );
        let found = found.map(|mut row| {
            row.acting_id = id.to_string();
            row.acked_in = row.recipient.clone();
            row
        });
        let found = match found {
            Ok(mut row) if row.sender == from => {
                let copy: Option<(String, String, bool)> = self
                    .conn
                    .query_row(
                        "SELECT id, recipient, withdrawn_at IS NOT NULL FROM messages WHERE original_id = ?1
                          ORDER BY id LIMIT 1",
                        params![id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .ok();
                if let Some((copy_id, copy_to, copy_withdrawn)) = copy {
                    row.acting_id = copy_id;
                    row.acked_in = copy_to;
                    row.acked_members = None;
                    row.withdrawn = row.withdrawn || copy_withdrawn;
                }
                Ok(row)
            }
            other => other,
        };
        match found {
            Ok(row) if row.sender == from => Ok(Ok(row)),
            Ok(_) => Ok(Err(Refusal::NotSender)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(Err(Refusal::NotFound)),
            Err(e) => Err(e),
        }
    }

    /// Withdraw message `id`, which only its sender `from` can do, and only until its recipient's
    /// mailbox acks it. `Ok(true)` is a withdrawal made now, `Ok(false)` one already made: asking
    /// twice is the same as once. The row is kept, marked, never deleted.
    ///
    /// The checks and the write are one transaction, so an ack cannot land between them.
    pub fn withdraw(&self, id: &str, from: &str) -> Result<std::result::Result<bool, Refusal>> {
        let tx = self.write_tx()?;
        let row = match self.row_sent_by(id, from)? {
            Ok(row) => row,
            Err(why) => return Ok(Err(why)),
        };
        if row.withdrawn {
            return Ok(Ok(false));
        }
        if self.is_acked(&row.acked_in, row.acked_members.as_deref(), &row.acting_id)? {
            return Ok(Err(Refusal::Acked));
        }
        self.mark_withdrawn(id)?;
        if row.acting_id != id {
            self.mark_withdrawn(&row.acting_id)?;
        }
        tx.commit()?;
        Ok(Ok(true))
    }

    /// Replace message `id` with `m`: withdraw the old one and store the new one, which records
    /// what it replaces, in one transaction. Everything `withdraw` checks, plus the same recipient,
    /// and the old one must not be withdrawn already. Returns the new message's id.
    pub fn replace(
        &self,
        id: &str,
        m: &NewMessage,
        receipt: bool,
    ) -> Result<std::result::Result<String, Refusal>> {
        self.replace_signed(id, m, receipt, None)
    }

    /// `replace`, with the address whose key verified THIS request (or `None`). The new message is
    /// marked only by that, never by what it replaces.
    pub fn replace_signed(
        &self,
        id: &str,
        m: &NewMessage,
        receipt: bool,
        signed_by: Option<&str>,
    ) -> Result<std::result::Result<String, Refusal>> {
        let tx = self.write_tx()?;
        let row = match self.row_sent_by(id, &m.from)? {
            Ok(row) => row,
            Err(why) => return Ok(Err(why)),
        };
        if row.withdrawn {
            return Ok(Err(Refusal::Withdrawn));
        }
        if row.recipient != m.to {
            return Ok(Err(Refusal::OtherRecipient));
        }
        if self.is_acked(&row.acked_in, row.acked_members.as_deref(), &row.acting_id)? {
            return Ok(Err(Refusal::Acked));
        }
        // The replacement is a message sent now, so it takes the group's members as they are now.
        // A group that has gone empty since refuses it, and the original stays as it was.
        if let Some(why) = self.group_refusal(&m.to)? {
            return Ok(Err(Refusal::NoGroup(why)));
        }
        self.mark_withdrawn(id)?;
        if row.acting_id != id {
            self.mark_withdrawn(&row.acting_id)?;
        }
        let new_id = self.insert(m, receipt, Some(id), signed_by)?;
        tx.commit()?;
        Ok(Ok(new_id))
    }

    /// Where message `id` stands, for the address that sent it.
    pub fn status(&self, id: &str, from: &str) -> Result<std::result::Result<State, Refusal>> {
        let row = match self.row_sent_by(id, from)? {
            Ok(row) => row,
            Err(why) => return Ok(Err(why)),
        };
        if row.withdrawn {
            let by: Option<String> = self
                .conn
                .query_row("SELECT MIN(id) FROM messages WHERE replaces = ?1", params![id], |r| r.get(0))?;
            return Ok(Ok(by.map_or(State::Withdrawn, |by| State::Replaced { by })));
        }
        let acked = self.is_acked(&row.acked_in, row.acked_members.as_deref(), &row.acting_id)?;
        Ok(Ok(if acked { State::Acked } else { State::Unread }))
    }

    /// A write transaction taken up front, so the reads that decide a change and the change are
    /// not interleaved with another writer's. Dropped without `commit`, it rolls back.
    fn write_tx(&self) -> Result<rusqlite::Transaction<'_>> {
        rusqlite::Transaction::new_unchecked(&self.conn, rusqlite::TransactionBehavior::Immediate)
    }

    fn mark_withdrawn(&self, id: &str) -> Result<()> {
        let now = ts_of(time::OffsetDateTime::now_utc());
        self.conn.execute("UPDATE messages SET withdrawn_at = ?1 WHERE id = ?2", params![now, id])?;
        Ok(())
    }

    /// Hold `m` until `due`, a time in `ts_of` form. Returns the timer's id.
    pub fn set_timer(&self, m: &NewMessage, due: &str, now: time::OffsetDateTime) -> Result<String> {
        self.set_timer_signed(m, due, now, None)
    }

    /// `set_timer`, remembering the address whose key verified the request (or `None`): the message
    /// the timer becomes carries it.
    pub fn set_timer_signed(
        &self,
        m: &NewMessage,
        due: &str,
        now: time::OffsetDateTime,
        signed_by: Option<&str>,
    ) -> Result<String> {
        let (id, set_at) = mint_at(now);
        let tid = format!("t{id}");
        self.conn.execute(
            "INSERT INTO timers(id, due, set_at, sender, recipient, kind, subject, body, reply_to, signed_by)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![tid, due, set_at, m.from, m.to, m.kind, m.subject, m.body, m.reply_to, signed_by],
        )?;
        Ok(tid)
    }

    /// Turn every timer due at `now` into an ordinary message, ids minted now, oldest due first.
    /// One transaction: a timer is either still held or delivered, never both and never neither.
    pub fn fire_due(&self, now: time::OffsetDateTime) -> Result<Vec<Message>> {
        Ok(self.fire_due_checked(now, &|_, _| Ok(()))?.0)
    }

    /// `fire_due`, asking `allow` about each timer before it becomes a message. A timer `allow`
    /// refuses, or whose group has no members now, is dropped (it is not held for another try) and
    /// returned with the reason, for the caller to log. A timer to a group takes the group's members
    /// as they are when it comes due: that is when it is sent.
    pub fn fire_due_checked(
        &self,
        now: time::OffsetDateTime,
        allow: &dyn Fn(&Store, &Timer) -> std::result::Result<(), String>,
    ) -> Result<(Vec<Message>, Vec<Dropped>)> {
        let now_ts = ts_of(now);
        let tx = self.conn.unchecked_transaction()?;
        let due: Vec<Timer> = {
            let mut stmt = tx.prepare(
                "SELECT id, due, set_at, sender, recipient, kind, subject, body, reply_to
                   FROM timers WHERE due <= ?1 ORDER BY due ASC, id ASC",
            )?;
            let rows = stmt.query_map(params![now_ts], timer_row)?;
            rows.collect::<Result<Vec<_>>>()?
        };
        let mut ids = Vec::new();
        let mut dropped = Vec::new();
        for t in &due {
            let verdict = match allow(self, t) {
                Err(why) => Err(why),
                Ok(()) if is_group_address(&t.to) => {
                    let list = self.list_entries(&t.to)?;
                    if list.is_empty() {
                        Err(group_refusal_text(&t.to))
                    } else {
                        Ok(Some(list.join("\n")))
                    }
                }
                Ok(()) => Ok(None),
            };
            let members = match verdict {
                Ok(m) => m,
                Err(why) => {
                    tx.execute("DELETE FROM timers WHERE id = ?1", params![t.id])?;
                    dropped.push((t.clone(), why));
                    continue;
                }
            };
            let newest: Option<String> = tx.query_row("SELECT MAX(id) FROM messages", [], |r| r.get(0))?;
            let (id, ts) = mint_after(newest.as_deref(), now);
            tx.execute(
                "INSERT INTO messages(id, ts, sender, recipient, kind, subject, body, reply_to, signed_by, group_members, to_self)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, (SELECT signed_by FROM timers WHERE id = ?9), ?10, ?11)",
                params![id, ts, t.from, t.to, t.kind, t.subject, t.body, t.reply_to, t.id, members, is_self_send(&t.from, &t.to).then_some(1)],
            )?;
            tx.execute("DELETE FROM timers WHERE id = ?1", params![t.id])?;
            ids.push(id);
        }
        tx.commit()?;
        let mut out = Vec::new();
        for id in ids {
            if let Some(m) = self.by_id(&id)? {
                out.push(m);
            }
        }
        Ok((out, dropped))
    }

    /// Timers `addr` set, or that are held for it (or for a name it answers to), soonest first.
    pub fn timers_for(&self, addr: &str) -> Result<Vec<Timer>> {
        let names = self.names_for(&self.mailbox_of(addr)?)?;
        let mut stmt = self.conn.prepare(
            "SELECT id, due, set_at, sender, recipient, kind, subject, body, reply_to
               FROM timers ORDER BY due ASC, id ASC",
        )?;
        let rows = stmt.query_map([], timer_row)?;
        let mut out = Vec::new();
        for row in rows {
            let t = row?;
            if t.from == addr || names.iter().any(|n| addr_matches(&t.to, n)) {
                out.push(t);
            }
        }
        Ok(out)
    }

    /// Drop a held timer. Only its sender can: a recipient that doesn't want it acks it once it
    /// arrives, like any message.
    pub fn cancel_timer(&self, id: &str, sender: &str) -> Result<bool> {
        let n = self.conn.execute("DELETE FROM timers WHERE id = ?1 AND sender = ?2", params![id, sender])?;
        Ok(n > 0)
    }

    /// Every name `addr` answers to: itself, plus every alias that resolves to it.
    ///
    /// Transitive, because migrations chain. `a -> b` then `b -> c` leaves mail sent to `a` owned
    /// by `c`, and a single-level lookup strands it at `b`, which by then has no session behind it.
    /// Membership is checked before each push, so a cycle terminates instead of walking forever.
    pub fn names_for(&self, addr: &str) -> Result<Vec<String>> {
        let mut names = vec![addr.to_string()];
        let mut i = 0;
        while i < names.len() {
            let cur = names[i].clone();
            let mut stmt = self.conn.prepare("SELECT alias FROM aliases WHERE target = ?1")?;
            let rows = stmt.query_map(params![cur], |r| r.get::<_, String>(0))?;
            for r in rows {
                let alias = r?;
                if !names.contains(&alias) {
                    names.push(alias);
                }
            }
            i += 1;
        }
        Ok(names)
    }

    /// The address that actually owns this mailbox: follow the alias chain to its end.
    ///
    /// One mailbox, one cursor. Everything that reads or advances a reading position resolves
    /// through here first, so an ack under a predecessor's name advances the same cursor a read
    /// under the successor's name consults. Without it the predecessor kept a cursor nothing could
    /// ever move again, and went on reporting mail the mailbox had already acked.
    ///
    /// A cycle — `migrate a -> b` then `migrate b -> a`, which is operator error — stops at the
    /// first repeat rather than hanging the broker.
    /// Why `addr` cannot be acked at all, or `None` if some mailbox really answers to it.
    ///
    /// Aliases are resolved first, because acking a migrated-away name is legitimate — that is what
    /// the alias exists for. What this refuses is a name no registration answers to. Writing that
    /// cursor would succeed at the SQL level and report success to the caller while meaning
    /// nothing, so a mistyped address looks handled while the real mailbox keeps every message
    /// unacked and replays the lot on each reconnect.
    pub fn unknown_mailbox_refusal(&self, addr: &str) -> Result<Option<String>> {
        let owner = self.mailbox_of(addr)?;
        let known: bool = self
            .conn
            .query_row("SELECT 1 FROM registry WHERE addr = ?1", params![owner], |_| Ok(true))
            .unwrap_or(false);
        if known {
            return Ok(None);
        }
        Ok(Some(format!(
            "no registration answers to '{addr}'. Refusing to ack: the cursor would be written for \
             a mailbox that does not exist, and the ack would report success — so a mistyped \
             address reads as handled while the real mailbox replays every message forever."
        )))
    }

    pub fn mailbox_of(&self, addr: &str) -> Result<String> {
        let mut cur = addr.to_string();
        let mut seen = vec![cur.clone()];
        loop {
            let next: Option<String> = self
                .conn
                .query_row("SELECT target FROM aliases WHERE alias = ?1", params![cur], |r| {
                    r.get(0)
                })
                .ok();
            match next {
                Some(t) if !seen.contains(&t) => {
                    seen.push(t.clone());
                    cur = t;
                }
                _ => return Ok(cur),
            }
        }
    }

    /// Has anything ever been addressed to this exact name, including by wildcard?
    ///
    /// Deliberately does NOT consider aliases: its only caller asks about a migration's successor
    /// *after* the alias has been written, and counting the predecessor's mail there would answer
    /// the wrong question. Paid once per migration, never per delivery.
    fn any_mail_addressed_to_name(&self, name: &str) -> Result<bool> {
        let mut stmt = self.conn.prepare("SELECT DISTINCT recipient, group_members FROM messages")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)))?;
        for r in rows {
            let (recipient, members) = r?;
            let hit = match members {
                Some(m) => m.split('\n').any(|p| addr_matches(p, name)),
                None => addr_matches(&recipient, name),
            };
            if hit {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Migrate a mailbox: `to` starts answering to `from` as well, and inherits its reading
    /// position so `from`'s undelivered mail is actually visible.
    ///
    /// Both halves are required. The alias alone is not enough: `to` was registered later, so its
    /// cursor sits at the head and it would see none of `from`'s backlog — the same
    /// "a new address gets no history" rule that normally protects against flooding would silently
    /// defeat the migration. Taking the *older* cursor is what makes the mail appear, and taking
    /// the older one rather than `from`'s outright means migrating twice cannot move a cursor
    /// forwards and skip mail.
    ///
    /// The stored `to` field on existing messages is never rewritten: what was actually sent stays
    /// true, and the alias is resolved at read time instead.
    pub fn migrate(&self, from: &str, to: &str) -> Result<(usize, String)> {
        let (_, now) = mint_id();
        self.conn.execute(
            "INSERT OR REPLACE INTO aliases(alias, target, created_at) VALUES (?1, ?2, ?3)",
            params![from, to, now],
        )?;
        let from_cursor: Option<String> = self
            .conn
            .query_row("SELECT up_to FROM cursors WHERE addr = ?1", params![from], |r| r.get(0))
            .ok();
        let to_cursor: Option<String> = self
            .conn
            .query_row("SELECT up_to FROM cursors WHERE addr = ?1", params![to], |r| r.get(0))
            .ok();

        let adopted = match (from_cursor, to_cursor) {
            (Some(f), Some(t)) => {
                if f < t {
                    f
                } else {
                    t
                }
            }
            // ABSENT IS NOT THE SAME AS "AT THE BEGINNING", and reading it that way redelivered the
            // predecessor's entire acked history on every migration into a fresh address. A missing
            // cursor came back as the empty string, which sorts before every id, so the minimum was
            // always the beginning — and a migrating session cannot tell a replay from something it
            // genuinely missed. A successor with no mailbox of its own has nothing to preserve, so
            // it takes the predecessor's position instead.
            //
            // The exception is mail already addressed to the successor's own name: there the
            // beginning is the only adoption that cannot strand it.
            (Some(f), None) => {
                if self.any_mail_addressed_to_name(to)? {
                    String::new()
                } else {
                    f
                }
            }
            (None, Some(t)) => t,
            (None, None) => String::new(),
        };

        // A migration is a statement that `to` is a real address, so give it a registry row. Without
        // one it has no `peers` entry at all, and a session that migrated and then subscribed was
        // left draining its mail while every other session read the roster and saw only the
        // predecessor, offline — this project's signature failure, healthy-looking and disconnected.
        //
        // Never overwrite an existing row: one written by a real SessionStart hook carries a repo
        // and cwd that this cannot know.
        let registered: bool = self
            .conn
            .query_row("SELECT 1 FROM registry WHERE addr = ?1", params![to], |_| Ok(true))
            .unwrap_or(false);
        if !registered {
            self.register(&Registration {
                addr: to.to_string(),
                session_id: String::new(),
                // Unknown, and honestly so: migrate creates this row on the successor's behalf and
                // has no idea which build that session runs.
                version: String::new(),
                machine: to.split('/').next().unwrap_or_default().to_string(),
                repo: String::new(),
                cwd: String::new(),
                pid: 0,
            })?;
        }

        self.conn.execute(
            "INSERT INTO cursors(addr, up_to) VALUES (?1, ?2)
             ON CONFLICT(addr) DO UPDATE SET up_to = ?2",
            params![to, adopted],
        )?;
        let now_pending = self.pending_for(to)?.len();
        Ok((now_pending, adopted))
    }

    pub fn aliases_of(&self, target: &str) -> Result<Vec<String>> {
        let mut stmt =
            self.conn.prepare("SELECT alias FROM aliases WHERE target = ?1 ORDER BY alias")?;
        let rows = stmt.query_map(params![target], |r| r.get::<_, String>(0))?;
        rows.collect()
    }

    /// Undelivered messages for `addr`, oldest first. Idempotent until acked.
    ///
    /// A message that was drained is not pending anywhere: its copy is. The alias a drain writes
    /// makes the repo mailbox answer to the session's name, so without this the original, still
    /// addressed to that name and above the repo cursor, would show beside its own copy.
    pub fn pending_for(&self, addr: &str) -> Result<Vec<Message>> {
        let mut out = Vec::new();
        self.pending_each(&[addr], true, &mut |_, m| out.push(m.clone()))?;
        Ok(out)
    }

    /// What is pending for each of `addrs`, in one pass over `messages` however many they are:
    /// `hit(i, m)` for each message pending for `addrs[i]`, oldest first. This is the unread rule;
    /// `pending_for` is its one-address case. With `body` false every body is left empty, so a
    /// caller that only counts does not read them.
    pub fn pending_each(&self, addrs: &[&str], body: bool, hit: &mut dyn FnMut(usize, &Message)) -> Result<()> {
        struct View {
            owner: String,
            names: Vec<String>,
            cursor: String,
            floors: Vec<(String, String)>,
        }
        let mut views = Vec::with_capacity(addrs.len());
        for addr in addrs {
            // Resolve to the mailbox first. An aliased name has no reading position of its own any
            // more, and consulting the stale one it kept is what left a migrated-from address
            // reporting mail the mailbox had already acked, with no ack able to move the number.
            let owner = self.mailbox_of(addr)?;
            let names = self.names_for(&owner)?;
            let cursor: String = self
                .conn
                .query_row("SELECT up_to FROM cursors WHERE addr = ?1", params![owner], |r| r.get(0))
                .unwrap_or_default();
            // A name that is a drained session's gets a floor: its own cursor, which the drain moved
            // past everything the session had read or that was copied. Mail addressed to it above
            // the floor arrived after the drain and is the repo mailbox's; mail at or below it was
            // the session's (acked, or copied), and the alias must not hand the repo that history as
            // unread.
            let mut floors = Vec::new();
            for n in names.iter().filter(|n| **n != owner) {
                if self.is_drained(n)? {
                    floors.push((n.clone(), self.cursor_of(n)?));
                }
            }
            views.push(View { owner, names, cursor, floors });
        }
        // Read from the oldest reading position; each row is then held against each address's own.
        let Some(low) = views.iter().map(|v| v.cursor.as_str()).min() else { return Ok(()) };

        let cols = if body { MESSAGE_COLS.to_string() } else { MESSAGE_COLS.replacen("body,", "'',", 1) };
        // `own_too`: the sender's own address gets this row as well. Decided by what is stored, so
        // a row from before `to_self` existed (NULL) stays hidden from its sender.
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {cols}, (kind = 'timer' OR drained_from IS NOT NULL OR to_self IS 1) AS own_too
               FROM messages
              WHERE id > ?1 AND withdrawn_at IS NULL
                AND id NOT IN (SELECT original_id FROM messages WHERE original_id IS NOT NULL)
              ORDER BY id ASC"
        ))?;
        let rows = stmt.query_map(params![low], |r| Ok((message_row(r)?, r.get::<_, bool>("own_too")?)))?;

        // Pattern matching stays in Rust rather than SQL GLOB: one implementation, directly unit
        // tested, with no dependency on SQLite's glob dialect quirks.
        //
        // Matched against every name an address answers to, so a migrated mailbox receives mail that
        // was addressed to its predecessor. A sender is still excluded by its own address, except
        // from the rows marked `own_too`.
        for row in rows {
            let (m, own_too) = row?;
            for (i, v) in views.iter().enumerate() {
                if m.id <= v.cursor || (m.from == v.owner && !own_too) {
                    continue;
                }
                let addressed = v.names.iter().any(|n| {
                    reaches(&m, n)
                        && v.floors.iter().find(|(f, _)| f == n).is_none_or(|(_, floor)| m.id > *floor)
                });
                if addressed {
                    hit(i, &m);
                }
            }
        }
        Ok(())
    }

    /// Read a single stored message back. Used by `/send` so the pushed frame is the row that was
    /// actually persisted, rather than a reconstruction of it — if the two ever disagreed, the
    /// recipient would see something no replay could reproduce.
    pub fn by_id(&self, id: &str) -> Result<Option<Message>> {
        let mut stmt = self.conn.prepare(
            &format!("SELECT {MESSAGE_COLS}
               FROM messages WHERE id = ?1"),
        )?;
        let mut rows = stmt.query_map(params![id], message_row)?;
        rows.next().transpose()
    }

    /// Advance the cursor. Never moves backwards.
    ///
    /// Resolved to the mailbox, so an ack under any name it answers to advances the one cursor it
    /// has. A session acking under its predecessor's name would otherwise write to a cursor nothing
    /// consults, and be shown the same mail on every reconnect.
    ///
    /// Returns the delivery receipts this ack made, already stored, for the caller to push: one for
    /// each message that asked for one (`send --receipt`) and that this ack is the first to pass.
    /// The receipts and the cursor move in one transaction, so a receipt is made once, however the
    /// ack is repeated.
    pub fn ack(&self, addr: &str, up_to: &str) -> Result<Vec<Message>> {
        self.ack_by(addr, up_to, None)
    }

    /// `ack`, naming the session that acked (`by`). Each drained copy this ack is the first to pass
    /// is marked `handled_by` and `handled_at`, in the same transaction as the cursor, so who took
    /// a copy is recorded once and survives a restart. An ack that names nobody marks nothing.
    pub fn ack_by(&self, addr: &str, up_to: &str, by: Option<&str>) -> Result<Vec<Message>> {
        // REFUSE ANYTHING THAT IS NOT AN ID. The cursor is compared lexicographically, so a stray
        // string is not a slightly-wrong cursor — prose sorts above every id that can ever be
        // minted, and this mailbox would then match nothing for the rest of its life. Silently.
        // An error is recoverable; a silenced inbox is not, and nothing in `peers` or `pending`
        // would ever hint at the cause.
        if let Some(why) = cursor_refusal(addr, up_to) {
            return Err(rusqlite::Error::InvalidParameterName(why));
        }
        if let Some(why) = self.unknown_mailbox_refusal(addr)? {
            return Err(rusqlite::Error::InvalidParameterName(why));
        }
        let owner = self.mailbox_of(addr)?;
        let tx = self.write_tx()?;
        let before = self.cursor_of(&owner)?;
        self.conn.execute(
            "INSERT INTO cursors(addr, up_to) VALUES (?1, ?2)
             ON CONFLICT(addr) DO UPDATE SET up_to = ?2 WHERE ?2 > cursors.up_to",
            params![owner, up_to],
        )?;
        let made = if up_to > before.as_str() { self.issue_receipts(&owner, &before, up_to)? } else { Vec::new() };
        if let (Some(by), true) = (by, up_to > before.as_str()) {
            self.mark_handled(&owner, &before, up_to, by)?;
        }
        tx.commit()?;
        made.iter().filter_map(|id| self.by_id(id).transpose()).collect()
    }

    /// Mark the drained copies in `(before, up_to]` that `owner` holds as handled by `by`, now.
    fn mark_handled(&self, owner: &str, before: &str, up_to: &str, by: &str) -> Result<()> {
        let copies: Vec<(String, String)> = {
            let mut stmt = self.conn.prepare(
                "SELECT id, recipient FROM messages
                  WHERE handled_by IS NULL AND id > ?1 AND id <= ?2
                    AND (drained_from IS NOT NULL
                         OR (recipient IN (SELECT addr FROM drainable WHERE drained_at IS NOT NULL)
                             AND id > COALESCE((SELECT up_to FROM cursors WHERE cursors.addr = messages.recipient), '')
                             AND id NOT IN (SELECT original_id FROM messages WHERE original_id IS NOT NULL)))",
            )?;
            let rows = stmt.query_map(params![before, up_to], |r| Ok((r.get(0)?, r.get(1)?)))?;
            rows.collect::<Result<_>>()?
        };
        let now = ts_of(time::OffsetDateTime::now_utc());
        for (id, recipient) in copies {
            if self.mailbox_of(&recipient)? == owner {
                self.conn.execute(
                    "UPDATE messages SET handled_by = ?1, handled_at = ?2 WHERE id = ?3",
                    params![by, now, id],
                )?;
            }
        }
        Ok(())
    }

    /// Send each flagged message in `(before, up_to]` that `owner` receives its sender's receipt,
    /// and mark it done so no later ack repeats it. Returns the receipts' ids.
    ///
    /// Never for a withdrawn message: it was taken back, so nobody read it. A message a mailbox
    /// received that was addressed to a pattern is receipted by whichever mailbox acks it first.
    fn issue_receipts(&self, owner: &str, before: &str, up_to: &str) -> Result<Vec<String>> {
        let flagged: Vec<FlaggedRow> = {
            let mut stmt = self.conn.prepare(
                "SELECT id, sender, recipient, subject, original_id, group_members FROM messages
                  WHERE receipt = 1 AND receipted_at IS NULL AND withdrawn_at IS NULL
                    AND id > ?1 AND id <= ?2 AND (sender <> ?3 OR to_self = 1)
                    AND id NOT IN (SELECT original_id FROM messages WHERE original_id IS NOT NULL)
                  ORDER BY id ASC",
            )?;
            let rows = stmt.query_map(params![before, up_to, owner], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))
            })?;
            rows.collect::<Result<_>>()?
        };
        let names = self.names_for(owner)?;
        let now = ts_of(time::OffsetDateTime::now_utc());
        let mut made = Vec::new();
        for (copy_id, sender, recipient, subject, original, members) in flagged {
            let hit = |n: &String| match &members {
                Some(m) => m.split('\n').any(|p| addr_matches(p, n)),
                None => addr_matches(&recipient, n),
            };
            if !names.iter().any(hit) {
                continue;
            }
            self.conn.execute("UPDATE messages SET receipted_at = ?1 WHERE id = ?2", params![now, copy_id])?;
            // A drained copy is receipted under the id its sender holds: the original's.
            let id = original.unwrap_or(copy_id);
            self.conn.execute("UPDATE messages SET receipted_at = ?1 WHERE id = ?2 AND receipted_at IS NULL", params![now, id])?;
            let receipt = NewMessage {
                from: RECEIPT_FROM.into(),
                to: sender,
                kind: RECEIPT_KIND.into(),
                subject: format!("receipt: {id} acked"),
                body: format!("id: {id}\nsubject: {subject}\nrecipient: {owner}\nacked at: {now}\n"),
                reply_to: String::new(),
            };
            made.push(self.insert(&receipt, false, None, None)?);
        }
        Ok(made)
    }

    /// Stored history for an address, independent of the cursor.
    ///
    /// Delivery is push-only, and a notification can be truncated by whatever renders it. Without
    /// this there was no way to recover the rest of a long message: the only copy a session could
    /// reach was the undelivered one, so replaying it required *not* having acked, and after an ack
    /// it was unrecoverable. Long messages were effectively lossy. This reads the stored rows, so
    /// acked or not makes no difference.
    ///
    /// Unlike `pending_for`, this deliberately ignores the cursor and does **not** advance it.
    pub fn history(&self, addr: &str, since: Option<&str>, limit: usize) -> Result<Vec<Message>> {
        let since = since.unwrap_or("");
        let mut stmt = self.conn.prepare(
            &format!("SELECT {MESSAGE_COLS}
               FROM messages
              WHERE id > ?1
              ORDER BY id ASC"),
        )?;
        let rows = stmt.query_map(params![since], message_row)?;
        // Sent-or-received: a session recovering a conversation wants both halves, not just inbound.
        // Aliases count too, so a migrated mailbox can read its predecessor's history.
        let names = self.names_for(addr)?;
        let mut out = Vec::new();
        for row in rows {
            let m = row?;
            if names.iter().any(|n| reaches(&m, n) || &m.from == n) {
                out.push(m);
            }
        }
        if out.len() > limit {
            out = out.split_off(out.len() - limit);
        }
        Ok(out)
    }

    /// Addresses that have never joined the bus, older than `cutoff_ts`.
    ///
    /// Expired far more aggressively than joined addresses (hours, not days). "Never joined" means
    /// never registered and never subscribed. It used to mean only "never subscribed", which since
    /// 0.4.18 describes every working mailbox; see `register`.
    pub fn stale_provisional(&self, cutoff_ts: &str) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT addr FROM registry
              WHERE provisional = 1 AND registered_at < ?1 ORDER BY addr",
        )?;
        let rows = stmt.query_map(params![cutoff_ts], |r| r.get::<_, String>(0))?;
        let addrs: Vec<String> = rows.collect::<Result<Vec<_>>>()?;
        self.without_trafficked(addrs)
    }

    /// Drop any address that took part, or that still holds unread mail. THE single place
    /// bulk-retirement candidates are filtered.
    ///
    /// It exists as its own function because the guard has now been added to one query and missed on
    /// another twice: first the stranding check went into the `forget` handler and the sweeper
    /// bypassed it, then this guard went into `stale_provisional` and `stale_registrations` - the
    /// `prune --days` path - bypassed it. Both callers now go through here, so a third candidate
    /// query cannot silently be the unguarded one.
    ///
    /// Two predicates rather than one, because the first version of this collapsed them and was
    /// wrong in both directions at once: it counted a broadcast as participation (freezing a whole
    /// machine's registry forever) while relying on that same over-broad match to prevent stranding.
    /// Narrowing it alone would have traded a leak for lost mail.
    ///
    /// `forget` deliberately does NOT use this: retiring a trafficked address by explicit human
    /// action is legitimate, which is why that path reports what it strands instead of refusing.
    fn without_trafficked(&self, addrs: Vec<String>) -> Result<Vec<String>> {
        let mut out = Vec::new();
        for addr in addrs {
            if self.has_traffic(&addr)? || self.has_pending(&addr)? {
                continue;
            }
            out.push(addr);
        }
        Ok(out)
    }

    /// Has this address ever sent or been sent anything?
    ///
    /// Traffic is proof of participation, and it outranks the `provisional` flag. The flag means
    /// "has never subscribed *since promotion existed*" — for any address registered before that
    /// change it means "no record either way", and those two are not the same thing. Nothing
    /// distinguished them, so the sweeper deleted the second kind: `machine-b/agent-msg-bus.1956ec12`
    /// had subscribed, sent, and received, but subscribed *before* promotion shipped, so its flag
    /// still read provisional and it was swept along with genuine churn.
    ///
    /// "Has never joined" and "has traffic" must not be able to be true at once. When they are, the
    /// traffic is the stronger signal.
    pub fn has_traffic(&self, addr: &str) -> Result<bool> {
        // A timer set by or held for this address: it will be mail, and the address is real.
        let held: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM timers WHERE sender = ?1 OR recipient = ?1",
            params![addr],
            |r| r.get(0),
        )?;
        if held > 0 {
            return Ok(true);
        }
        let sent: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM messages WHERE sender = ?1",
            params![addr],
            |r| r.get(0),
        )?;
        if sent > 0 {
            return Ok(true);
        }
        // Deliberately an equality test, NOT `addr_matches`. A wildcard recipient is how a
        // broadcast reaches this address, so pattern-matching is correct for DELIVERY - but
        // retention asks whether THIS address took part, and "someone addressed the whole
        // machine once" is not evidence that it did. Matching patterns here meant a single
        // historical `machine-b/*` froze every machine-b address, past and future, permanently
        // unsweepable - the machine's registry could then only ever grow. Undelivered
        // broadcast mail is protected by `has_pending` instead, which is the narrower thing
        // that was actually worth protecting.
        let addressed: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM messages WHERE recipient = ?1",
            params![addr],
            |r| r.get(0),
        )?;
        Ok(addressed > 0)
    }

    /// Does this address still hold mail nobody has read?
    ///
    /// Separate from `has_traffic` because the two answer different questions, and a broadcast is
    /// where they come apart: receiving one is not participation, but sweeping an address that has
    /// not read one yet still destroys a message. `retire` only *reports* what it strands, so the
    /// prevention has to live in the candidate query.
    fn has_pending(&self, addr: &str) -> Result<bool> {
        Ok(!self.pending_owned_by(addr)?.is_empty())
    }

    /// Mail this address holds **as a mailbox of its own** — empty for a name that is only an alias.
    ///
    /// `pending_for` answers "what would a session reading this name see", so it resolves an alias
    /// to the mailbox that now owns it. That is right for delivery and for a roster count, and
    /// wrong for every question of the form *what is lost if this registry row goes away*: an alias
    /// row carries nothing, because the alias keeps resolving and the mail keeps arriving.
    ///
    /// Worth its own function rather than a guard at each call site, because that guard has already
    /// been added to one candidate query and missed on another twice — see `without_trafficked`.
    pub fn pending_owned_by(&self, addr: &str) -> Result<Vec<Message>> {
        if self.mailbox_of(addr)? != addr {
            return Ok(Vec::new());
        }
        self.pending_for(addr)
    }

    /// Registrations with no live socket that have not re-registered since `cutoff_ts`.
    ///
    /// The registry grows once per session-directory combination and nothing ever removes an entry,
    /// so it accrues dead addresses. That matters for two reasons beyond tidiness: a wildcard send
    /// fans out to every dead address (each accumulating pending that nothing will ever ack), and a
    /// dead address that is later reclaimed keeps its old cursor and gets flooded with backlog —
    /// the exact behaviour the "a new address gets no history" rule exists to prevent.
    ///
    /// Liveness is not knowable here; the caller filters on the hub.
    pub fn stale_registrations(&self, cutoff_ts: &str) -> Result<Vec<Registration>> {
        let mut stmt = self.conn.prepare(
            "SELECT addr, session_id, machine, repo, cwd, pid
               FROM registry WHERE registered_at < ?1 ORDER BY addr",
        )?;
        let rows = stmt.query_map(params![cutoff_ts], |r| {
            Ok(Registration {
                // Not selected: this query only feeds sweep candidacy, which has nothing to do with
                // which build an address last registered with.
                version: String::new(),
                addr: r.get(0)?,
                session_id: r.get(1)?,
                machine: r.get(2)?,
                repo: r.get(3)?,
                cwd: r.get(4)?,
                pid: r.get(5)?,
            })
        })?;
        let all: Vec<Registration> = rows.collect::<Result<Vec<_>>>()?;
        // Same guard as the provisional path. `prune --days N` used to bypass it entirely, so a
        // trafficked address could be retired in bulk and its mail stranded.
        let keep = self.without_trafficked(all.iter().map(|r| r.addr.clone()).collect())?;
        Ok(all.into_iter().filter(|r| keep.contains(&r.addr)).collect())
    }

    /// Does any registered address answer to this `to` pattern?
    ///
    /// The difference between "queued for a session that has not subscribed yet" and "queued for an
    /// address that does not exist" is the difference between patience and a typo, and the sender
    /// cannot tell them apart from the outside.
    pub fn recipient_is_known(&self, to: &str) -> Result<bool> {
        let mut stmt = self.conn.prepare("SELECT addr FROM registry")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        for r in rows {
            let addr = r?;
            if addr_matches(to, &addr) {
                return Ok(true);
            }
            // An alias is a real name too: mail to a migrated-from address is not orphaned.
            if !self.names_for(&addr)?.iter().all(|n| !addr_matches(to, n)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Does a registered mailbox answer to what `m` was sent to? For a group message: to any of its
    /// members, so a broadcast whose members exist is never an orphan, and one whose members all
    /// went is.
    pub fn message_is_known(&self, m: &Message) -> Result<bool> {
        match &m.group_members {
            None => self.recipient_is_known(&m.to),
            Some(members) => {
                for p in members {
                    if self.recipient_is_known(p)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
    }

    /// Messages addressed to something no registration answers to.
    ///
    /// This is storage with no owner: it is not a stale registry entry, so nothing enumerates it and
    /// neither `forget` nor `prune` can reach it. Without a way to list it, a mistyped recipient is
    /// accepted, stored forever, and invisible — the sender having been told it would be delivered.
    pub fn orphaned_messages(&self, limit: usize) -> Result<Vec<Message>> {
        self.orphaned_messages_where(limit, |_| true)
    }

    /// The newest `limit` orphaned messages among those `keep` accepts.
    pub fn orphaned_messages_where(
        &self,
        limit: usize,
        keep: impl Fn(&Message) -> bool,
    ) -> Result<Vec<Message>> {
        let mut stmt = self.conn.prepare(
            &format!("SELECT {MESSAGE_COLS}
               FROM messages ORDER BY id DESC"),
        )?;
        let rows = stmt.query_map([], message_row)?;
        let mut out = Vec::new();
        for row in rows {
            let m = row?;
            if out.len() >= limit {
                break;
            }
            if keep(&m) && !self.message_is_known(&m)? {
                out.push(m);
            }
        }
        Ok(out)
    }

    /// Delete a stored message outright. The only way to clear orphaned mail, since there is no
    /// registration for `forget` to remove.
    pub fn delete_message(&self, id: &str) -> Result<bool> {
        let n = self.conn.execute("DELETE FROM messages WHERE id = ?1", params![id])?;
        Ok(n > 0)
    }

    /// Retire an address: drop its registration and its cursor.
    ///
    /// Messages already sent to it stay in `messages` — this removes the *identity*, not history.
    /// Needed because a bad registration would otherwise sit in `peers` forever, and a stale
    /// address that looks live is the kind of thing that gets trusted later.
    pub fn forget(&self, addr: &str) -> Result<bool> {
        Ok(self.retire(addr)?.0)
    }

    /// Retire an address, reporting how many undelivered messages it strands.
    ///
    /// Returns `(existed, stranded)`. The stranding count is computed HERE, before the deletion, so
    /// every caller receives it. It used to be computed in the `forget` HTTP handler instead — and
    /// the sweeper, a second caller added later, therefore stranded mail silently on a 30-minute
    /// timer. Fixing a caller rather than the invariant is what allowed that.
    pub fn retire(&self, addr: &str) -> Result<(bool, usize)> {
        let held: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM timers WHERE recipient = ?1", params![addr], |r| r.get(0))
            .unwrap_or(0);
        let stranded = self.pending_owned_by(addr).map(|v| v.len()).unwrap_or(0) + held as usize;
        let n = self.conn.execute("DELETE FROM registry WHERE addr = ?1", params![addr])?;
        self.conn.execute("DELETE FROM cursors WHERE addr = ?1", params![addr])?;
        self.conn.execute("DELETE FROM drainable WHERE addr = ?1", params![addr])?;
        Ok((n > 0, stranded))
    }

    /// Addresses on the bus. By default only those that have actually joined — `peers` answers
    /// "who is here", and an address that has never subscribed is not.
    pub fn peers(&self, include_provisional: bool) -> Result<Vec<Registration>> {
        // An address that is now only an alias is not a second participant — it is another name for
        // one mailbox, and it already appears on that mailbox's row under `aliases`. Left in, it
        // shows up as a session of its own, permanently offline, carrying a `pending` count nothing
        // drains; that row is exactly what a peer reads to decide whether the session is reachable.
        let sql = if include_provisional {
            "SELECT addr, session_id, machine, repo, cwd, pid, version FROM registry
              WHERE addr NOT IN (SELECT alias FROM aliases) ORDER BY addr"
        } else {
            "SELECT addr, session_id, machine, repo, cwd, pid, version FROM registry
              WHERE provisional = 0 AND addr NOT IN (SELECT alias FROM aliases) ORDER BY addr"
        };
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt.query_map([], |r| {
            Ok(Registration {
                version: r.get(6)?,
                addr: r.get(0)?,
                session_id: r.get(1)?,
                machine: r.get(2)?,
                repo: r.get(3)?,
                cwd: r.get(4)?,
                pid: r.get(5)?,
            })
        })?;
        rows.collect()
    }

    /// Each address registered on `machine` with unread mail of one of `kinds`, and what a launcher
    /// decides on: the session that last registered it, how much is waiting, of which kinds, since
    /// when, and the newest such id, which a launcher keeps so it starts a session once per message.
    ///
    /// Read-only: it moves no cursor and writes no registry row, because a launcher asks on a timer.
    /// Kinds compare without case. Provisional rows count: an address that can receive is a mailbox
    /// a launcher may want to open, whether or not it ever subscribed.
    /// Every registered mailbox a message addressed to `to` reaches, with its machine: matched
    /// against every name the mailbox answers to, as live delivery is, so mail to a name a mailbox
    /// inherited by migration counts for it. Aliases are not mailboxes of their own.
    pub fn reached_by(&self, to: &str) -> Result<Vec<(String, String)>> {
        self.reached_by_where(|n| addr_matches(to, n))
    }

    /// `reached_by` for a stored message, which for a group is its members as they were sent.
    pub fn reached_by_message(&self, m: &Message) -> Result<Vec<(String, String)>> {
        self.reached_by_where(|n| reaches(m, n))
    }

    fn reached_by_where(&self, hit: impl Fn(&str) -> bool) -> Result<Vec<(String, String)>> {
        let mut stmt = self.conn.prepare(
            "SELECT addr, machine FROM registry WHERE addr NOT IN (SELECT alias FROM aliases) ORDER BY addr",
        )?;
        let rows: Vec<(String, String)> =
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<_>>()?;
        let mut out = Vec::new();
        for (addr, machine) in rows {
            if self.names_for(&addr)?.iter().any(|n| hit(n)) {
                out.push((addr, machine));
            }
        }
        Ok(out)
    }

    pub fn waking_on(&self, machine: &str, kinds: &[String]) -> Result<Vec<Waiting>> {
        let wanted: Vec<String> = kinds.iter().map(|k| k.to_lowercase()).collect();
        let mut stmt = self.conn.prepare(
            "SELECT addr, session_id, cwd, registered_at FROM registry
              WHERE machine = ?1 AND addr NOT IN (SELECT alias FROM aliases) ORDER BY addr",
        )?;
        let rows: Vec<(String, String, String, String)> = stmt
            .query_map(params![machine], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<Result<_>>()?;
        let mut out = Vec::new();
        let mut mail: Vec<Vec<Message>> = vec![Vec::new(); rows.len()];
        let names: Vec<&str> = rows.iter().map(|r| r.0.as_str()).collect();
        self.pending_each(&names, false, &mut |i, m| {
            if wanted.contains(&m.kind.to_lowercase()) {
                mail[i].push(m.clone());
            }
        })?;
        for ((addr, session_id, cwd, registered_at), waking) in rows.into_iter().zip(mail) {
            let (Some(oldest), Some(newest)) = (waking.first(), waking.last()) else { continue };
            let mut found: Vec<String> = waking.iter().map(|m| m.kind.to_lowercase()).collect();
            found.sort();
            found.dedup();
            let given = |s: String| if s.is_empty() { None } else { Some(s) };
            out.push(Waiting {
                oldest_ts: oldest.ts.clone(),
                newest_id: newest.id.clone(),
                pending: waking.len(),
                kinds: found,
                address: addr,
                session_id: given(session_id),
                cwd: given(cwd),
                registered_at: given(registered_at),
            });
        }
        Ok(out)
    }
}

/// Why a send to `group` is refused when it has no members: unknown and empty read the same, since a
/// group exists only as its members.
fn group_refusal_text(group: &str) -> String {
    format!("`{group}` is unknown or has no members, so nothing was sent")
}

fn request_row(r: &rusqlite::Row) -> rusqlite::Result<ListRequest> {
    Ok(ListRequest {
        id: r.get(0)?,
        list: r.get(1)?,
        action: r.get(2)?,
        entry: r.get(3)?,
        asker: r.get(4)?,
        machine: r.get(5)?,
        reason: r.get(6)?,
        state: r.get(7)?,
        created_at: r.get(8)?,
        decided_at: r.get(9)?,
        answered_at: r.get(10)?,
    })
}

const REQUEST_COLS: &str =
    "id, list, action, entry, asker, machine, reason, state, created_at, decided_at, answered_at";

/// Groups and send lists, and the requests to change them (docs/broadcast-groups.md). Every read is
/// from the table, so a change made by `group add` at the host is seen by a running broker at once.
impl Store {
    /// The entries of `list`, sorted.
    pub fn list_entries(&self, list: &str) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare("SELECT entry FROM list_entries WHERE list = ?1 ORDER BY entry")?;
        let rows = stmt.query_map(params![list], |r| r.get::<_, String>(0))?;
        rows.collect()
    }

    /// Every list with entries, under `prefix` (`group/`, `send/`) if given, each with its entries.
    pub fn all_lists(&self, prefix: Option<&str>) -> Result<Vec<(String, Vec<String>)>> {
        let mut stmt = self.conn.prepare("SELECT list, entry FROM list_entries ORDER BY list, entry")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        let mut out: Vec<(String, Vec<String>)> = Vec::new();
        for row in rows {
            let (list, entry) = row?;
            if prefix.is_some_and(|p| !list.starts_with(p)) {
                continue;
            }
            match out.last_mut() {
                Some((l, entries)) if *l == list => entries.push(entry),
                _ => out.push((list, vec![entry])),
            }
        }
        Ok(out)
    }

    /// Why a send to `to` cannot be made, or `None`: `to` names a group that is unknown or empty, or
    /// a group with a wildcard in it. Nothing is stored for a send this refuses.
    pub fn group_refusal(&self, to: &str) -> Result<Option<String>> {
        if !is_group_address(to) {
            return Ok(None);
        }
        if list_kind(to).is_err() {
            return Ok(Some(format!("`{to}` is not a group name: a group is `group/` and one plain name")));
        }
        Ok(self.list_entries(to)?.is_empty().then(|| group_refusal_text(to)))
    }

    /// Put `entry` on `list`, as the owner does at the host. `Ok(false)`: it was there already.
    pub fn list_add(&self, list: &str, entry: &str) -> Result<std::result::Result<bool, String>> {
        if let Some(why) = entry_refusal(list, entry, true) {
            return Ok(Err(why));
        }
        let n = self.conn.execute(
            "INSERT OR IGNORE INTO list_entries(list, entry, added_at) VALUES (?1, ?2, ?3)",
            params![list, entry, ts_of(time::OffsetDateTime::now_utc())],
        )?;
        Ok(Ok(n > 0))
    }

    /// Take `entry` off `list`. `Ok(false)`: it was not there.
    pub fn list_remove(&self, list: &str, entry: &str) -> Result<std::result::Result<bool, String>> {
        if let Err(why) = list_kind(list) {
            return Ok(Err(why));
        }
        let n = self.conn.execute("DELETE FROM list_entries WHERE list = ?1 AND entry = ?2", params![list, entry])?;
        Ok(Ok(n > 0))
    }

    /// May the sender `from`, on a machine whose sends are limited, send to `to`? `Err(why)`: no. The
    /// list is `send/<from>`; a sender with none reaches nobody, a wildcard is never allowed, and a
    /// group is allowed only if it is listed by name.
    pub fn send_allowed(&self, from: &str, to: &str) -> Result<std::result::Result<(), String>> {
        if to.contains('*') {
            return Ok(Err(format!(
                "{from}'s sends are limited to a list of recipients, and `{to}` is a pattern: a limited sender names each recipient"
            )));
        }
        let list = format!("send/{from}");
        let entries = self.list_entries(&list)?;
        if entries.iter().any(|e| e == to) {
            return Ok(Ok(()));
        }
        Ok(Err(if entries.is_empty() {
            format!("{from}'s sends are limited and it has no list of recipients, so it may send to nobody; ask for `{to}` with `group request`")
        } else {
            format!("{from}'s sends are limited, and `{to}` is not on its list of recipients; ask for it with `group request`")
        }))
    }

    /// May the limited sender `from` send to `to`, which is not on its list, as an answer to the message
    /// `reply_to`? Only to the exact mailbox that wrote that message, only if it reached `from` and was
    /// not withdrawn, for `REPLY_DAYS` days, and `REPLIES_PER_MESSAGE` times. `key`: the send's repeat
    /// key, whose own stored message is not counted, so a repeat of the last answer is still answered.
    ///
    /// The caller holds the store from here until the answer is stored, or two sends at once could both
    /// be the fifth. Every reason a stranger's message could cause reads the same: a limited sender must
    /// not learn which ids exist in mailboxes it cannot read.
    pub fn reply_allowed(
        &self,
        from: &str,
        to: &str,
        reply_to: &str,
        key: Option<&str>,
        now: time::OffsetDateTime,
    ) -> Result<std::result::Result<(), String>> {
        let names = self.names_for(from)?;
        let found = self.by_id(reply_to)?.filter(|m| {
            m.from == to
                && m.from != from
                && !m.from.starts_with("broker/")
                && m.withdrawn_at.is_none()
                && names.iter().any(|n| reaches(m, n))
        });
        let Some(m) = found else {
            return Ok(Err(format!(
                "{from}'s sends are limited: `{to}` is not on its list of recipients, and reply_to names no message from it that {from} may answer"
            )));
        };
        if m.ts < ts_of(now - time::Duration::days(REPLY_DAYS)) {
            return Ok(Err(format!(
                "{from}'s sends are limited: `{to}` is not on its list of recipients, and the message it answers is more than {REPLY_DAYS} days old; ask for it with `group request`"
            )));
        }
        // A drained copy and its original are one message to answer.
        let root = m.original_id.as_deref().unwrap_or(&m.id);
        let sent: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM messages
              WHERE sender = ?1 AND recipient = ?2 AND (?4 IS NULL OR send_key IS NOT ?4)
                AND original_id IS NULL
                AND reply_to IN (SELECT id FROM messages WHERE id = ?3 OR original_id = ?3)",
            params![from, to, root, key],
            |r| r.get(0),
        )?;
        if sent >= REPLIES_PER_MESSAGE {
            return Ok(Err(format!(
                "{from}'s sends are limited: `{to}` is not on its list of recipients, and {from} has answered that message {REPLIES_PER_MESSAGE} times already; ask for it with `group request`"
            )));
        }
        Ok(Ok(()))
    }

    /// Every recipient on a send list of a sender on `machine`.
    pub fn send_recipients_of_machine(&self, machine: &str) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT entry FROM list_entries WHERE substr(list, 1, length(?1)) = ?1 ORDER BY entry",
        )?;
        let rows = stmt.query_map(params![format!("send/{machine}/")], |r| r.get::<_, String>(0))?;
        rows.collect()
    }

    /// Store a request to add or remove `entry` on `list`, for `asker` on `machine`. The caller has
    /// checked who may ask for what; this checks the shape of every field, that the change is not a
    /// no-op, that the same request is not waiting already, and the caps on what waits.
    #[allow(clippy::too_many_arguments)]
    pub fn request_list(
        &self,
        list: &str,
        action: &str,
        entry: &str,
        asker: &str,
        machine: &str,
        reason: &str,
    ) -> Result<RequestOutcome> {
        if !matches!(action, "add" | "remove") {
            return Ok(RequestOutcome::Refused("the action is `add` or `remove`".into()));
        }
        if let Some(why) = entry_refusal(list, entry, false) {
            return Ok(RequestOutcome::Refused(why));
        }
        if !is_plain_address(asker) || is_group_machine(asker) || !is_plain_address(&format!("{machine}/x")) {
            return Ok(RequestOutcome::Refused(format!("`{asker}` is not one plain address")));
        }
        let tx = self.write_tx()?;
        let present = self.list_entries(list)?.iter().any(|e| e == entry);
        if (action == "add") == present {
            return Ok(RequestOutcome::Refused(if present {
                format!("`{entry}` is on {list} already")
            } else {
                format!("`{entry}` is not on {list}, so there is nothing to remove")
            }));
        }
        let same: Option<i64> = self
            .conn
            .query_row(
                "SELECT id FROM list_requests WHERE state = 'waiting' AND list = ?1 AND action = ?2 AND entry = ?3 AND asker = ?4",
                params![list, action, entry, asker],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(id) = same {
            return Ok(RequestOutcome::Duplicate(id));
        }
        let waiting = |col: &str, v: &str| -> Result<i64> {
            self.conn.query_row(
                &format!("SELECT COUNT(*) FROM list_requests WHERE state = 'waiting' AND {col} = ?1"),
                params![v],
                |r| r.get(0),
            )
        };
        if waiting("asker", asker)? >= REQUESTS_PER_ASKER {
            return Ok(RequestOutcome::Refused(format!(
                "{asker} has {REQUESTS_PER_ASKER} requests waiting already; wait for the owner to answer them"
            )));
        }
        if waiting("machine", machine)? >= REQUESTS_PER_MACHINE {
            return Ok(RequestOutcome::Refused(format!(
                "machine {machine} has {REQUESTS_PER_MACHINE} requests waiting already; wait for the owner to answer them"
            )));
        }
        self.conn.execute(
            "INSERT INTO list_requests(list, action, entry, asker, machine, reason, state, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'waiting', ?7)",
            params![list, action, entry, asker, machine, clean_reason(reason), ts_of(time::OffsetDateTime::now_utc())],
        )?;
        let id = self.conn.last_insert_rowid();
        tx.commit()?;
        Ok(RequestOutcome::Stored(id))
    }

    pub fn request_by_id(&self, id: i64) -> Result<Option<ListRequest>> {
        self.conn
            .query_row(&format!("SELECT {REQUEST_COLS} FROM list_requests WHERE id = ?1"), params![id], request_row)
            .optional()
    }

    /// The requests in `state` (all of them for `None`), oldest first.
    pub fn requests(&self, state: Option<&str>) -> Result<Vec<ListRequest>> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {REQUEST_COLS} FROM list_requests WHERE (?1 IS NULL OR state = ?1) ORDER BY id"
        ))?;
        let rows = stmt.query_map(params![state], request_row)?;
        rows.collect()
    }

    /// Approve request `id`: make its change and mark it approved, in one transaction. `expect` must
    /// be what the request says (`ListRequest::expectation`); the owner read it, so a request that
    /// says something else is not approved. `Err(why)` changes nothing; for a mismatch it says what
    /// the request really says.
    pub fn approve_request(&self, id: i64, expect: &str) -> Result<std::result::Result<ListRequest, String>> {
        let tx = self.write_tx()?;
        let Some(req) = self.request_by_id(id)? else {
            return Ok(Err(format!("there is no request {id}")));
        };
        if req.state != "waiting" {
            return Ok(Err(format!("request {id} is {} already; nothing was changed", req.state)));
        }
        if expect.trim() != req.expectation() {
            return Ok(Err(format!(
                "request {id} says `{}`, not `{}`; nothing was changed",
                req.expectation(),
                expect.trim()
            )));
        }
        // Valid when it was stored; checked again, so a row put there by hand cannot slip a pattern in.
        if let Some(why) = entry_refusal(&req.list, &req.entry, false) {
            return Ok(Err(format!("request {id} cannot be applied: {why}")));
        }
        let now = ts_of(time::OffsetDateTime::now_utc());
        if req.action == "add" {
            self.conn.execute(
                "INSERT OR IGNORE INTO list_entries(list, entry, added_at) VALUES (?1, ?2, ?3)",
                params![req.list, req.entry, now],
            )?;
        } else {
            self.conn.execute("DELETE FROM list_entries WHERE list = ?1 AND entry = ?2", params![req.list, req.entry])?;
        }
        self.conn.execute(
            "UPDATE list_requests SET state = 'approved', decided_at = ?2 WHERE id = ?1",
            params![id, now],
        )?;
        tx.commit()?;
        Ok(Ok(self.request_by_id(id)?.unwrap_or(req)))
    }

    /// Refuse request `id`: mark it refused, and change nothing else.
    pub fn refuse_request(&self, id: i64) -> Result<std::result::Result<ListRequest, String>> {
        let tx = self.write_tx()?;
        let Some(req) = self.request_by_id(id)? else {
            return Ok(Err(format!("there is no request {id}")));
        };
        if req.state != "waiting" {
            return Ok(Err(format!("request {id} is {} already; nothing was changed", req.state)));
        }
        self.conn.execute(
            "UPDATE list_requests SET state = 'refused', decided_at = ?2 WHERE id = ?1",
            params![id, ts_of(time::OffsetDateTime::now_utc())],
        )?;
        tx.commit()?;
        Ok(Ok(self.request_by_id(id)?.unwrap_or(req)))
    }

    /// Requests decided at the host whose asker has not been sent the answer yet.
    pub fn unanswered_requests(&self) -> Result<Vec<ListRequest>> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {REQUEST_COLS} FROM list_requests WHERE state <> 'waiting' AND answered_at IS NULL ORDER BY id"
        ))?;
        let rows = stmt.query_map([], request_row)?;
        rows.collect()
    }

    /// Store the answer to decided request `req` as a message to its asker, and mark it answered, in
    /// one transaction. The asker's mailbox gets a cursor first if it has none, so the answer is
    /// unread there and never an orphan. Returns the message, for the caller to push.
    pub fn answer_request(&self, req: &ListRequest, notice: &NewMessage) -> Result<Option<Message>> {
        let tx = self.write_tx()?;
        let open: bool = self
            .conn
            .query_row("SELECT answered_at IS NULL FROM list_requests WHERE id = ?1", params![req.id], |r| r.get(0))
            .unwrap_or(false);
        if !open {
            return Ok(None);
        }
        let machine = req.asker.split('/').next().unwrap_or_default();
        self.ensure_registered(&req.asker, machine)?;
        let id = self.insert(notice, false, None, None)?;
        self.conn.execute(
            "UPDATE list_requests SET answered_at = ?2 WHERE id = ?1",
            params![req.id, ts_of(time::OffsetDateTime::now_utc())],
        )?;
        tx.commit()?;
        self.by_id(&id)
    }

    /// Tell the operator at `to` of every list entry not told of yet, in the one message `notice`
    /// makes of them, and mark them told, in one transaction: a broker that stops halfway neither
    /// loses the report nor sends it twice. It compares tables, so it finds an entry however it got
    /// there. `None`: nothing new.
    pub fn report_entries(
        &self,
        to: &str,
        notice: &dyn Fn(&[NewEntry]) -> NewMessage,
    ) -> Result<Option<(Message, usize)>> {
        const UNTOLD: &str = "FROM list_entries e WHERE NOT EXISTS (SELECT 1 FROM list_reported r
              WHERE r.list = e.list AND r.entry = e.entry AND r.added_at = e.added_at)";
        // Asked every second and almost always empty, so it takes no write lock to find that out.
        let any: bool = self.conn.query_row(&format!("SELECT EXISTS (SELECT 1 {UNTOLD})"), [], |r| r.get(0))?;
        if !any {
            return Ok(None);
        }
        let tx = self.write_tx()?;
        // `approve_request` writes one time as both `added_at` and `decided_at`, so an approval of an
        // entry that was there already is not credited with it.
        let rows: Vec<(i64, NewEntry)> = {
            let mut stmt = self.conn.prepare(&format!(
                "SELECT u.rowid, u.list, u.entry, u.added_at, q.id, q.asker
                   FROM (SELECT e.rowid, e.list, e.entry, e.added_at {UNTOLD}) u
                   LEFT JOIN list_requests q ON q.id = (SELECT MIN(id) FROM list_requests
                         WHERE state = 'approved' AND action = 'add' AND list = u.list
                           AND entry = u.entry AND decided_at = u.added_at)
                  ORDER BY u.added_at, u.rowid"
            ))?;
            let rows = stmt.query_map([], |r| {
                let id: Option<i64> = r.get(4)?;
                Ok((
                    r.get(0)?,
                    NewEntry {
                        list: plain_name(r.get_ref(1)?),
                        entry: plain_name(r.get_ref(2)?),
                        added_at: plain_name(r.get_ref(3)?),
                        request: id.map(|id| Ok::<_, rusqlite::Error>((id, plain_name(r.get_ref(5)?)))).transpose()?,
                    },
                ))
            })?;
            rows.collect::<Result<_>>()?
        };
        if rows.is_empty() {
            return Ok(None);
        }
        for (rowid, _) in &rows {
            self.conn.execute(
                "INSERT OR IGNORE INTO list_reported(list, entry, added_at)
                 SELECT list, entry, added_at FROM list_entries WHERE rowid = ?1",
                params![rowid],
            )?;
        }
        let entries: Vec<NewEntry> = rows.into_iter().map(|(_, e)| e).collect();
        // A mailbox nothing has registered yet starts reading at the newest message when it does, so
        // it is made first or the report would be skipped. An entry is told of once only.
        self.ensure_registered(to, to.split('/').next().unwrap_or_default())?;
        let id = self.insert(&notice(&entries), false, None, None)?;
        tx.commit()?;
        Ok(self.by_id(&id)?.map(|m| (m, entries.len())))
    }

    /// Store a notice to the operator of a new request. Its mailbox is made first, as for
    /// `report_entries`, or a session that registers it later would start past the notice.
    pub fn store_notice(&self, notice: &NewMessage) -> Result<Option<Message>> {
        let tx = self.write_tx()?;
        self.ensure_registered(&notice.to, notice.to.split('/').next().unwrap_or_default())?;
        let id = self.insert(notice, false, None, None)?;
        tx.commit()?;
        self.by_id(&id)
    }
}

/// One address's waking mail, as `waking_on` reports it. An empty stored field is `None`, so a
/// launcher reads "never registered by a session" as null rather than as an id of "".
#[derive(Debug, Clone, Serialize)]
pub struct Waiting {
    pub address: String,
    pub session_id: Option<String>,
    pub cwd: Option<String>,
    pub registered_at: Option<String>,
    pub pending: usize,
    pub kinds: Vec<String>,
    pub oldest_ts: String,
    pub newest_id: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> Store {
        Store::open(":memory:").unwrap()
    }

    fn reg(addr: &str) -> Registration {
        Registration {
            addr: addr.into(),
            session_id: format!("sess-{addr}"),
            machine: "machine-a".into(),
            repo: "homelab".into(),
            cwd: "C:/x".into(),
            pid: 1,
            version: "9.9.9-test".into(),
        }
    }

    fn msg(from: &str, to: &str, subject: &str) -> NewMessage {
        NewMessage {
            from: from.into(),
            to: to.into(),
            kind: "fyi".into(),
            subject: subject.into(),
            body: "b".into(),
            reply_to: String::new(),
        }
    }

    // ---- ids never go backwards --------------------------------------------
    //
    // A cursor is "everything above this id", so an id minted below one already stored is never
    // unread for a reader that has acked past it. The clock alone used to decide, so a clock
    // stepped back, by a time-sync correction or a restart into an earlier time, could do exactly
    // that, and nothing would report it.

    /// Stores a message under a given id, as a broker whose clock ran ahead would have.
    fn stored_at(s: &Store, id: &str, from: &str, to: &str) {
        s.conn
            .execute(
                "INSERT INTO messages(id, ts, sender, recipient, kind, subject, body, reply_to)
                 VALUES (?1, '2099-01-01T00:00:00.000Z', ?2, ?3, 'fyi', 'ahead', 'b', '')",
                params![id, from, to],
            )
            .unwrap();
    }

    #[test]
    fn a_new_id_is_never_below_one_already_stored() {
        let s = store();
        stored_at(&s, "20990101T000000000-000000005", "machine-a/sender", "machine-a/reader");
        let id = s.send(&msg("machine-a/sender", "machine-a/reader", "after")).unwrap();
        assert!(
            id.as_str() > "20990101T000000000-000000005",
            "minted {id} below the newest stored id"
        );
        assert!(is_message_id(&id), "{id} is not a message id");
    }

    /// The failure as a reader meets it: mail sent after the clock stepped back never shows up.
    #[test]
    fn mail_sent_after_the_clock_steps_back_is_still_unread() {
        let s = store();
        s.register(&reg("machine-a/reader")).unwrap();
        stored_at(&s, "20990101T000000000-000000005", "machine-a/sender", "machine-a/reader");
        s.ack("machine-a/reader", "20990101T000000000-000000005").unwrap();
        s.send(&msg("machine-a/sender", "machine-a/reader", "after the step")).unwrap();
        let pending = s.pending_for("machine-a/reader").unwrap();
        assert_eq!(
            pending.iter().map(|m| m.subject.as_str()).collect::<Vec<_>>(),
            ["after the step"],
            "the new message was minted below the reader's cursor"
        );
    }

    #[test]
    fn with_the_clock_ahead_of_the_newest_id_the_clock_decides() {
        let now = time::macros::datetime!(2026-10-21 09:30:15.250 UTC);
        let (id, ts) = mint_after(Some("20261021T093015100-000000007"), now);
        assert!(id.starts_with("20261021T093015250-"), "{id}");
        assert_eq!(ts, "2026-10-21T09:30:15.250Z");
    }

    /// Behind the newest id, the new one keeps that id's time and counts on from it, so it sorts
    /// directly above it. `ts` stays the real time of sending.
    #[test]
    fn with_the_clock_behind_the_newest_id_the_id_counts_on_from_it() {
        let now = time::macros::datetime!(2026-10-21 09:30:15.250 UTC);
        let (id, ts) = mint_after(Some("20261021T093016000-000000041"), now);
        assert_eq!(id, "20261021T093016000-000000042");
        assert_eq!(ts, "2026-10-21T09:30:15.250Z");
    }

    #[test]
    fn an_empty_store_mints_from_the_clock() {
        let now = time::macros::datetime!(2026-10-21 09:30:15.250 UTC);
        let (id, _) = mint_after(None, now);
        assert!(id.starts_with("20261021T093015250-"), "{id}");
    }

    // ---- read filters -----------------------------------------------------

    /// This is the whole reason `--since` cannot be left unchecked: a timestamp is not a slightly
    /// wrong cursor, it is one that matches every row in the table.
    #[test]
    fn a_timestamp_sorts_below_every_message_id_of_its_own_year_or_later() {
        // The `-` at index 4 is what does it: it sorts below every digit, so the comparison is
        // decided before the date is even reached.
        assert!("2026-09-11T23:00:00Z" < "20260911T102540928-000000296");
        assert!("2026-09-11T23:00:00Z" < "20260101T000000000-000000000");
        assert!("2026-09-11T23:00:00Z" < "29991231T235959999-999999999");
        // ⚠️ NOT below every id that could ever exist - only from its own year on. An earlier year
        // sorts below it, and an earlier draft of this test asserted otherwise and failed. The
        // guarantee being relied on is "matches every id this store can hold", and every id here is
        // minted with a four-digit year at least as large as the year in any timestamp a caller
        // would pass.
        assert!("2026-09-11T23:00:00Z" > "19990101T000000000-000000000");
    }

    #[test]
    fn a_timestamp_is_refused_as_a_read_filter_rather_than_matching_everything() {
        let why = since_refusal("2026-09-11T23:00:00Z")
            .expect("a timestamp was accepted as --since and would return the entire history");
        assert!(why.contains("message id"), "refusal does not say what was expected: {why}");
    }

    #[test]
    fn a_real_message_id_is_accepted_as_a_read_filter() {
        assert!(since_refusal("20260911T102540928-000000296").is_none());
    }

    /// The refusal has to carry the shape, or the caller's next guess is another wrong one.
    #[test]
    fn the_read_filter_refusal_names_the_shape_to_use() {
        let why = since_refusal("yesterday").unwrap();
        assert!(why.contains("YYYYMMDDThhmmssmmm"), "refusal does not show the shape: {why}");
    }

    #[test]
    fn an_empty_read_filter_is_refused_too() {
        assert!(since_refusal("").is_some(), "an empty --since was accepted");
    }

    // ---- addressing -------------------------------------------------------

    #[test]
    fn exact_address_matches() {
        assert!(addr_matches("machine-a/homelab", "machine-a/homelab"));
        assert!(!addr_matches("machine-a/homelab", "machine-a/machine-a"));
    }

    #[test]
    fn wildcards_match_across_device_and_role() {
        assert!(addr_matches("machine-a/*", "machine-a/homelab.loop"));
        assert!(addr_matches("*/*.photos", "machine-b/notes.photos"));
        assert!(addr_matches("machine-a/machine-a.*", "machine-a/machine-a.fixes"));
        assert!(!addr_matches("machine-a/*", "machine-b/notes"));
    }

    // ---- delivery ---------------------------------------------------------

    #[test]
    fn delivers_a_message_to_its_recipient() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        s.send(&msg("machine-a/a", "machine-a/b", "hello")).unwrap();

        let pending = s.pending_for("machine-a/b").unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].subject, "hello");
    }

    #[test]
    fn sender_never_receives_its_own_broadcast() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        s.send(&msg("machine-a/a", "machine-a/*", "broadcast")).unwrap();

        assert_eq!(s.pending_for("machine-a/a").unwrap().len(), 0, "sender got its own broadcast");
        assert_eq!(s.pending_for("machine-a/b").unwrap().len(), 1);
    }

    #[test]
    fn ack_advances_the_cursor() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        let id = s.send(&msg("machine-a/a", "machine-a/b", "one")).unwrap();
        s.ack("machine-a/b", &id).unwrap();
        assert_eq!(s.pending_for("machine-a/b").unwrap().len(), 0);
    }

    #[test]
    fn ack_never_moves_the_cursor_backwards() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        let first = s.send(&msg("machine-a/a", "machine-a/b", "one")).unwrap();
        let second = s.send(&msg("machine-a/a", "machine-a/b", "two")).unwrap();

        s.ack("machine-a/b", &second).unwrap();
        s.ack("machine-a/b", &first).unwrap(); // late/duplicate ack must not resurrect `two`
        assert_eq!(s.pending_for("machine-a/b").unwrap().len(), 0);
    }

    /// At-least-once, not at-most-once. The old bus consumed on read, so a crash between reading
    /// and displaying destroyed the message - that is how a reply from machine-a/homelab was lost.
    #[test]
    fn unacked_messages_replay() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        s.send(&msg("machine-a/a", "machine-a/b", "one")).unwrap();

        assert_eq!(s.pending_for("machine-a/b").unwrap().len(), 1);
        assert_eq!(s.pending_for("machine-a/b").unwrap().len(), 1, "reading consumed the message");
    }

    // ---- history and offline ----------------------------------------------

    /// The old bus flooded a watcher with the entire backlog on first attach. A never-before-seen
    /// address starts at the head instead.
    #[test]
    fn a_brand_new_address_does_not_receive_history() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.send(&msg("machine-a/a", "machine-a/*", "before anyone joined")).unwrap();

        s.register(&reg("machine-a/latecomer")).unwrap();
        assert_eq!(s.pending_for("machine-a/latecomer").unwrap().len(), 0);
    }

    /// The counterpart: a known address that was merely disconnected keeps its cursor, so mail sent
    /// while it was offline is waiting when it returns. This is what makes machine-b workable on a
    /// LAN-only bus.
    #[test]
    fn a_returning_address_still_gets_mail_sent_while_it_was_away() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-b/notes")).unwrap();

        s.send(&msg("machine-a/a", "machine-b/notes", "while you were out")).unwrap();
        s.register(&reg("machine-b/notes")).unwrap(); // reconnect: re-register, same address

        let pending = s.pending_for("machine-b/notes").unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].subject, "while you were out");
    }

    // ---- robustness --------------------------------------------------------

    /// The invariant that caught the worst bug in the old bus: 40 concurrent writers all exited 0,
    /// all printed "sent", and produced 35 lines. A single-writer smoke test passes happily on
    /// broken code, so this test exists specifically to not be that.
    #[test]
    fn concurrent_sends_lose_nothing() {
        use std::sync::Arc;
        let dir = crate::scratch::scratch(&format!("amb-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("concurrent.db");
        let _ = std::fs::remove_file(&path);
        let path = path.to_string_lossy().to_string();

        {
            let s = Store::open(&path).unwrap();
            s.register(&reg("machine-a/a")).unwrap();
            s.register(&reg("machine-a/b")).unwrap();
        }

        const WRITERS: usize = 100;
        let path = Arc::new(path);
        let mut handles = Vec::new();
        for i in 0..WRITERS {
            let p = Arc::clone(&path);
            handles.push(std::thread::spawn(move || {
                let s = Store::open(&p).unwrap();
                s.send(&msg("machine-a/a", "machine-a/b", &format!("m{i}"))).unwrap();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let s = Store::open(&path).unwrap();
        let pending = s.pending_for("machine-a/b").unwrap();
        assert_eq!(pending.len(), WRITERS, "messages were lost under concurrency");

        let mut ids: Vec<_> = pending.iter().map(|m| m.id.clone()).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), WRITERS, "duplicate ids minted under concurrency");
    }

    #[test]
    fn pending_is_ordered_oldest_first() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        for i in 0..10 {
            s.send(&msg("machine-a/a", "machine-a/b", &format!("m{i}"))).unwrap();
        }
        let pending = s.pending_for("machine-a/b").unwrap();
        let subjects: Vec<_> = pending.iter().map(|m| m.subject.as_str()).collect();
        assert_eq!(subjects[0], "m0");
        assert_eq!(subjects[9], "m9");
    }

    /// The gap this closes: delivery is push-only, so a notification truncated by whatever renders
    /// it left no way to recover the rest. The only reachable copy was the *undelivered* one, so
    /// replay required not having acked — and after an ack the text was gone for good.
    #[test]
    fn history_is_readable_after_acking_and_does_not_move_the_cursor() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        let id = s.send(&msg("machine-a/a", "machine-a/b", "a long message")).unwrap();

        s.ack("machine-a/b", &id).unwrap();
        assert_eq!(s.pending_for("machine-a/b").unwrap().len(), 0, "precondition: acked");

        let h = s.history("machine-a/b", None, 20).unwrap();
        assert_eq!(h.len(), 1, "acked message was unrecoverable");
        assert_eq!(h[0].subject, "a long message");
        assert_eq!(s.pending_for("machine-a/b").unwrap().len(), 0, "history advanced the cursor");
    }

    #[test]
    fn history_includes_messages_the_address_sent() {
        // Recovering a conversation means both halves, not just inbound.
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.send(&msg("machine-a/a", "machine-a/b", "outbound")).unwrap();
        let h = s.history("machine-a/a", None, 20).unwrap();
        assert_eq!(h.len(), 1);
        assert_eq!(h[0].subject, "outbound");
    }

    #[test]
    fn stale_registrations_respects_the_cutoff() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        // Everything registered now is newer than a past cutoff, so nothing is stale...
        assert!(s.stale_registrations("2000-01-01T00:00:00.000Z").unwrap().is_empty());
        // ...and everything is older than a future one.
        let all = s.stale_registrations("2999-01-01T00:00:00.000Z").unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].addr, "machine-a/a");
    }

    #[test]
    fn forget_removes_the_address_but_not_the_messages() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        s.send(&msg("machine-a/a", "machine-a/b", "keep me")).unwrap();

        assert!(s.forget("machine-a/b").unwrap());
        assert!(!s.forget("machine-a/b").unwrap(), "second forget should report nothing removed");
        assert_eq!(s.peers(true).unwrap().len(), 1);
        // History survives: forget retires an identity, not the record of what was said.
        assert_eq!(s.history("machine-a/b", None, 20).unwrap().len(), 1);
    }

    // ---- mailbox migration -------------------------------------------------

    /// The case this exists for: a session dies, its successor gets a different derived address,
    /// and mail already queued for the dead one must not be stranded.
    #[test]
    fn migrate_delivers_the_old_addresss_backlog_to_the_new_one() {
        let s = store();
        s.register(&reg("machine-a/sender")).unwrap();
        s.register(&reg("machine-a/homelab.old")).unwrap();
        s.send(&msg("machine-a/sender", "machine-a/homelab.old", "queued for the dead session")).unwrap();

        // The successor registers later, so its cursor starts at the head and it sees nothing.
        s.register(&reg("machine-a/homelab.new")).unwrap();
        assert_eq!(s.pending_for("machine-a/homelab.new").unwrap().len(), 0, "precondition");

        let (pending, _) = s.migrate("machine-a/homelab.old", "machine-a/homelab.new").unwrap();
        assert_eq!(pending, 1);
        let got = s.pending_for("machine-a/homelab.new").unwrap();
        assert_eq!(got.len(), 1, "backlog did not follow the migration");
        assert_eq!(got[0].subject, "queued for the dead session");
    }

    /// The alias alone is not enough, and this is the trap: without adopting the older cursor the
    /// successor is protected from the very backlog it is trying to inherit.
    #[test]
    fn migrate_adopts_the_older_cursor_not_the_newer() {
        let s = store();
        s.register(&reg("machine-a/sender")).unwrap();
        s.register(&reg("machine-a/a")).unwrap();
        s.send(&msg("machine-a/sender", "machine-a/a", "old mail")).unwrap();
        s.register(&reg("machine-a/b")).unwrap(); // cursor at head, ahead of a's

        let (_, adopted) = s.migrate("machine-a/a", "machine-a/b").unwrap();
        let a_cursor = s.pending_for("machine-a/a").unwrap();
        assert_eq!(a_cursor.len(), 1, "sanity: a still has its own backlog");
        assert!(adopted.is_empty() || adopted.as_str() < "20260805", "adopted cursor: {adopted}");
        assert_eq!(s.pending_for("machine-a/b").unwrap().len(), 1);
    }

    /// Migrating twice must not skip mail by dragging the cursor forwards.
    #[test]
    fn migrating_twice_never_moves_the_cursor_forwards() {
        let s = store();
        s.register(&reg("machine-a/sender")).unwrap();
        s.register(&reg("machine-a/a")).unwrap();
        s.send(&msg("machine-a/sender", "machine-a/a", "one")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();

        s.migrate("machine-a/a", "machine-a/b").unwrap();
        let first = s.pending_for("machine-a/b").unwrap().len();
        s.migrate("machine-a/a", "machine-a/b").unwrap();
        assert_eq!(s.pending_for("machine-a/b").unwrap().len(), first, "second migrate lost mail");
    }

    #[test]
    fn a_migrated_mailbox_receives_mail_still_addressed_to_the_old_name() {
        // Senders that have not learned the new address must keep working.
        let s = store();
        s.register(&reg("machine-a/sender")).unwrap();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        s.migrate("machine-a/a", "machine-a/b").unwrap();

        s.send(&msg("machine-a/sender", "machine-a/a", "sent to the old name")).unwrap();
        let got = s.pending_for("machine-a/b").unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].subject, "sent to the old name");
        assert_eq!(got[0].to, "machine-a/a", "stored `to` was rewritten; history must stay true");
    }

    #[test]
    fn migration_does_not_make_a_sender_receive_its_own_message() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        s.migrate("machine-a/a", "machine-a/b").unwrap();
        // b now answers to a. A broadcast from b must still not come back to b.
        s.send(&msg("machine-a/b", "machine-a/*", "broadcast")).unwrap();
        assert_eq!(s.pending_for("machine-a/b").unwrap().len(), 0);
    }

    // ---- provisional registration ------------------------------------------

    /// A provisional row stays out of `peers` while remaining a valid send target. It used to be
    /// what every registration produced; since registering became joining (see `register`), only
    /// `ensure_registered` and older brokers write one, so that is how these fixtures make it.
    #[test]
    fn a_provisional_row_is_hidden_from_peers_yet_still_receives() {
        let s = store();
        s.register(&reg("machine-a/sender")).unwrap();
        s.ensure_registered("machine-a/never-joined", "machine-a").unwrap();

        assert!(
            !s.peers(false).unwrap().iter().any(|p| p.addr == "machine-a/never-joined"),
            "a provisional address appeared in peers"
        );
        assert!(
            s.peers(true).unwrap().iter().any(|p| p.addr == "machine-a/never-joined"),
            "--all did not reveal it"
        );

        // Still addressable: this is the send-before-subscribe guarantee.
        s.send(&msg("machine-a/sender", "machine-a/never-joined", "queued before subscribing")).unwrap();
        assert_eq!(s.pending_for("machine-a/never-joined").unwrap().len(), 1);
    }

    #[test]
    fn subscribing_promotes_an_address_into_peers() {
        let s = store();
        s.ensure_registered("machine-a/joins", "machine-a").unwrap();
        assert!(!s.peers(false).unwrap().iter().any(|p| p.addr == "machine-a/joins"));
        s.promote("machine-a/joins").unwrap();
        assert!(s.peers(false).unwrap().iter().any(|p| p.addr == "machine-a/joins"));
    }

    /// A routine re-register must not hide an address that has already joined.
    #[test]
    fn re_registering_never_demotes_a_joined_address() {
        let s = store();
        s.register(&reg("machine-a/joins")).unwrap();
        s.promote("machine-a/joins").unwrap();
        s.register(&reg("machine-a/joins")).unwrap(); // e.g. the session restarted
        assert!(
            s.peers(false).unwrap().iter().any(|p| p.addr == "machine-a/joins"),
            "re-registering demoted a joined address"
        );
    }

    #[test]
    fn only_provisional_addresses_expire_on_the_short_clock() {
        let s = store();
        s.register(&reg("machine-a/joined")).unwrap();
        s.promote("machine-a/joined").unwrap();
        s.ensure_registered("machine-a/never", "machine-a").unwrap();

        let stale = s.stale_provisional("2999-01-01T00:00:00.000Z").unwrap();
        assert!(stale.contains(&"machine-a/never".to_string()));
        assert!(!stale.contains(&"machine-a/joined".to_string()), "a joined address was short-expired");
    }

    /// Reported 1 Oct 2026: SessionStart banners said "registered with the broker" while `whoami`,
    /// hours later, said NOT REGISTERED. Registering left the row provisional, only a subscription
    /// promoted it, and since sessions stopped subscribing by default (0.4.18) nothing ever did - so
    /// the sweeper forgot every quiet repo mailbox about six hours after its session started, and
    /// mail sent to it afterwards went to no registration at all.
    ///
    /// A registration is an explicit claim on an address. Under the polling model it is the only
    /// claim a session makes, so it has to be durable on its own.
    #[test]
    fn a_registered_address_is_never_short_expired_even_if_it_never_subscribes() {
        let s = store();
        s.register(&reg("machine-a/polls-only")).unwrap();
        let stale = s.stale_provisional("2999-01-01T00:00:00.000Z").unwrap();
        assert!(
            !stale.contains(&"machine-a/polls-only".to_string()),
            "a registered address that only polls was offered up for sweeping: {stale:?}"
        );
    }

    #[test]
    fn a_registered_address_is_listed_in_peers_without_subscribing() {
        let s = store();
        s.register(&reg("machine-a/polls-only")).unwrap();
        assert!(
            s.peers(false).unwrap().iter().any(|p| p.addr == "machine-a/polls-only"),
            "a registered address was hidden from peers because it never subscribed"
        );
    }

    /// The rows already on a deployed broker were written provisional. Re-registering - which every
    /// session start does - has to repair them, or the fix only reaches addresses created after it.
    #[test]
    fn re_registering_promotes_a_row_that_was_left_provisional() {
        let s = store();
        s.ensure_registered("machine-a/legacy", "machine-a").unwrap(); // a provisional row
        assert!(s
            .stale_provisional("2999-01-01T00:00:00.000Z")
            .unwrap()
            .contains(&"machine-a/legacy".to_string()));

        s.register(&reg("machine-a/legacy")).unwrap();
        assert!(
            !s.stale_provisional("2999-01-01T00:00:00.000Z")
                .unwrap()
                .contains(&"machine-a/legacy".to_string()),
            "re-registering left the row sweepable"
        );
        assert!(s.peers(false).unwrap().iter().any(|p| p.addr == "machine-a/legacy"));
    }

    // ---- orphaned mail -----------------------------------------------------

    /// Mail to an address nothing answers to is stored, undeliverable, and — before this — invisible
    /// to every listing, unreachable by `forget` (no registration to remove) and by `prune` (same).
    /// Found by machine-b while inventing a guaranteed-offline target for a test.
    #[test]
    fn mail_to_a_nonexistent_address_is_findable_and_clearable() {
        let s = store();
        s.register(&reg("machine-a/real")).unwrap();
        let good = s.send(&msg("machine-a/real", "machine-a/real2", "to a typo")).unwrap();
        s.register(&reg("machine-a/real2")).unwrap();
        let orphan = s.send(&msg("machine-a/real", "machine-a/does-not-exist", "orphaned")).unwrap();

        assert!(s.recipient_is_known("machine-a/real2").unwrap());
        assert!(!s.recipient_is_known("machine-a/does-not-exist").unwrap());

        let found = s.orphaned_messages(50).unwrap();
        assert_eq!(found.len(), 1, "expected exactly the orphan, got {found:?}");
        assert_eq!(found[0].id, orphan);
        assert!(found.iter().all(|m| m.id != good), "a deliverable message was called orphaned");

        assert!(s.delete_message(&orphan).unwrap());
        assert!(s.orphaned_messages(50).unwrap().is_empty());
    }

    /// A wildcard recipient is not orphaned just because it is a pattern.
    #[test]
    fn a_wildcard_recipient_counts_as_known_when_something_matches_it() {
        let s = store();
        s.register(&reg("machine-a/alpha")).unwrap();
        assert!(s.recipient_is_known("machine-a/*").unwrap());
        assert!(!s.recipient_is_known("machine-b/*").unwrap());
    }

    /// A migrated-from address still has an owner, so mail to it is not orphaned.
    #[test]
    fn an_alias_target_keeps_the_old_name_from_looking_orphaned() {
        let s = store();
        s.register(&reg("machine-a/new")).unwrap();
        s.migrate("machine-a/gone", "machine-a/new").unwrap();
        assert!(s.recipient_is_known("machine-a/gone").unwrap(), "an aliased name looked orphaned");
    }

    // ---- the sweeper must never take a participant --------------------------

    /// The real incident: `machine-b/agent-msg-bus.1956ec12` had subscribed, sent and received — but it
    /// subscribed *before* promotion shipped, so its stored flag still read provisional and the
    /// sweeper deleted it, stranding the offline-queue proof. `provisional` meant "never joined" for
    /// new rows and "no record either way" for old ones, and nothing told those apart.
    #[test]
    fn an_address_with_traffic_is_never_swept_however_old_or_provisional() {
        let s = store();
        s.ensure_registered("machine-a/participant", "machine-a").unwrap();
        s.ensure_registered("machine-a/genuine-churn", "machine-a").unwrap();
        // Traffic, but never promoted — exactly the pre-migration shape.
        s.send(&msg("machine-a/participant", "machine-a/somewhere", "I did things")).unwrap();

        let stale = s.stale_provisional("2999-01-01T00:00:00.000Z").unwrap();
        assert!(
            !stale.contains(&"machine-a/participant".to_string()),
            "an address with traffic was offered up for sweeping: {stale:?}"
        );
        assert!(
            stale.contains(&"machine-a/genuine-churn".to_string()),
            "genuine churn was not swept: {stale:?}"
        );
    }

    /// The `prune --days N` path bypassed the guard entirely - it had been added to
    /// `stale_provisional` only. Found by dry-running prune against the LIVE broker, which listed a
    /// trafficked address as sweepable. Both candidate queries now share one filter, so this asserts
    /// the other one.
    #[test]
    fn a_broadcast_alone_does_not_protect_an_address_from_sweeping() {
        // A wildcard recipient means "everyone on that machine", so `addr_matches` is right for
        // DELIVERY - but treating it as participation makes one historical `machine-b/*` broadcast
        // protect every address that machine will ever have, forever. Retention asks a different
        // question than delivery: did THIS address take part?
        let s = store();
        s.ensure_registered("machine-a/only-broadcast", "machine-a").unwrap();
        let id = s.send(&msg("machine-a/sender", "machine-a/*", "broadcast")).unwrap();
        s.ack("machine-a/only-broadcast", &id).unwrap();

        let stale = s.stale_provisional("2999-01-01T00:00:00.000Z").unwrap();
        assert!(
            stale.contains(&"machine-a/only-broadcast".to_string()),
            "a broadcast it had already read froze it permanently: {stale:?}"
        );
    }

    #[test]
    fn pending_mail_protects_an_address_even_when_it_arrived_by_broadcast() {
        // The other half. The sweeper only REPORTS stranding, so whatever prevents it has to be
        // in the candidate query. Narrowing participation without adding this would trade an
        // over-broad guard for stranded mail.
        let s = store();
        s.ensure_registered("machine-a/unread-broadcast", "machine-a").unwrap();
        s.send(&msg("machine-a/sender", "machine-a/*", "broadcast")).unwrap();

        let stale = s.stale_provisional("2999-01-01T00:00:00.000Z").unwrap();
        assert!(
            !stale.contains(&"machine-a/unread-broadcast".to_string()),
            "offered up an address holding undelivered mail: {stale:?}"
        );
    }

    #[test]
    fn the_age_based_prune_path_also_refuses_an_address_with_traffic() {
        let s = store();
        s.register(&reg("machine-a/participant")).unwrap();
        s.register(&reg("machine-a/genuine-churn")).unwrap();
        s.send(&msg("machine-a/other", "machine-a/participant", "traffic")).unwrap();

        let stale = s.stale_registrations("2999-01-01T00:00:00.000Z").unwrap();
        let addrs: Vec<String> = stale.into_iter().map(|r| r.addr).collect();
        assert!(
            !addrs.contains(&"machine-a/participant".to_string()),
            "the age path offered up a trafficked address: {addrs:?}"
        );
        assert!(
            addrs.contains(&"machine-a/genuine-churn".to_string()),
            "the age path stopped returning genuine churn: {addrs:?}"
        );
    }

    #[test]
    fn a_broadcast_is_delivery_not_participation_but_still_protects_unread_mail() {
        // This test used to assert the opposite - that a wildcard recipient counts as traffic -
        // written while fixing `machine-b/agent-msg-bus.1956ec12`. Checking the broker afterwards
        // showed that address had 1 sent and 3 EXACTLY-addressed messages, so the wildcard clause
        // was never what saved it: the generalisation went past the evidence, and the cost was
        // that one `machine-b/*` broadcast made every machine-b address unsweepable forever.
        //
        // What the incident actually needed is below - and the protection an unread broadcast
        // deserves now comes from pending mail, which is the narrower true reason.
        let s = store();
        s.register(&reg("machine-a/sender")).unwrap();
        s.ensure_registered("machine-a/quiet-receiver", "machine-a").unwrap();
        s.send(&msg("machine-a/sender", "machine-a/*", "broadcast")).unwrap();

        assert!(
            !s.has_traffic("machine-a/quiet-receiver").unwrap(),
            "a broadcast was counted as this address participating"
        );
        assert!(
            !s.stale_provisional("2999-01-01T00:00:00.000Z")
                .unwrap()
                .contains(&"machine-a/quiet-receiver".to_string()),
            "offered up an address holding an unread broadcast"
        );

        // Exact addressing IS participation, which is what 1956ec12 had.
        s.send(&msg("machine-a/sender", "machine-a/quiet-receiver", "direct")).unwrap();
        assert!(s.has_traffic("machine-a/quiet-receiver").unwrap());
    }

    /// Retirement must report what it strands, at the store level, so no caller can be the quiet
    /// one. The previous guard lived in the `forget` HTTP handler; the sweeper bypassed it.
    #[test]
    fn retire_reports_stranded_mail_to_every_caller() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/doomed")).unwrap();
        s.send(&msg("machine-a/a", "machine-a/doomed", "you will never read this")).unwrap();

        let (existed, stranded) = s.retire("machine-a/doomed").unwrap();
        assert!(existed);
        assert_eq!(stranded, 1, "retire did not report the mail it stranded");
    }

    #[test]
    fn peers_lists_registered_addresses() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-b/notes")).unwrap();
        let peers = s.peers(true).unwrap();
        assert_eq!(peers.len(), 2);
    }

    // ---- migration: a successor is a mailbox, not a second participant -----
    //
    // These encode findings reported from a live session on 3 Sep 2026, which did a legitimate
    // address change after its cwd moved and was left receiving mail while every peer's `peers`
    // output said it was offline. That is this project's signature failure shape: healthy-looking
    // and disconnected.

    /// `migrate` wrote an alias and a cursor and nothing else, so the successor had no registry
    /// row. It was subscribed and draining its backlog while `peers` listed only the OLD address,
    /// offline - a peer deciding whether it was reachable would have concluded no.
    #[test]
    fn migrate_gives_the_successor_a_registration_of_its_own() {
        let s = store();
        s.register(&reg("machine-a/old")).unwrap();
        s.migrate("machine-a/old", "machine-a/new").unwrap();
        let addrs: Vec<String> = s.peers(true).unwrap().into_iter().map(|r| r.addr).collect();
        assert!(
            addrs.contains(&"machine-a/new".to_string()),
            "the successor has no registry row, so no peer can see it: {addrs:?}"
        );
    }

    /// Once an address is an alias it is not a separate participant - it is a second name for one
    /// mailbox. Listing it as its own row shows the same session twice, one of them permanently
    /// "offline", which is the line a peer reads to decide whether to write to it.
    #[test]
    fn peers_does_not_list_an_address_that_is_now_only_an_alias() {
        let s = store();
        s.register(&reg("machine-a/old")).unwrap();
        s.register(&reg("machine-a/new")).unwrap();
        s.migrate("machine-a/old", "machine-a/new").unwrap();
        let addrs: Vec<String> = s.peers(true).unwrap().into_iter().map(|r| r.addr).collect();
        assert_eq!(
            addrs,
            vec!["machine-a/new".to_string()],
            "the predecessor is still listed as a peer in its own right: {addrs:?}"
        );
    }

    /// The count shown against an aliased name must be the mailbox's, not a tally frozen against a
    /// cursor nothing advances any more. Acks land on the target, so the alias's own cursor never
    /// moves again and its `pending` is stuck at whatever it was on the day of the migration.
    #[test]
    fn pending_for_an_alias_tracks_the_mailbox_it_now_belongs_to() {
        let s = store();
        s.register(&reg("machine-a/old")).unwrap();
        let id = s.send(&msg("machine-a/sender", "machine-a/old", "one")).unwrap();
        s.register(&reg("machine-a/new")).unwrap();
        s.migrate("machine-a/old", "machine-a/new").unwrap();
        s.ack("machine-a/new", &id).unwrap();
        assert_eq!(s.pending_for("machine-a/new").unwrap().len(), 0);
        assert_eq!(
            s.pending_for("machine-a/old").unwrap().len(),
            0,
            "the predecessor still reports mail the mailbox has already acked"
        );
    }

    /// An ack under any name the mailbox answers to advances the one cursor. Otherwise a session
    /// that acks under its old name writes to a cursor nothing reads, and the mail replays forever.
    #[test]
    fn an_ack_under_a_predecessors_name_advances_the_mailbox_cursor() {
        let s = store();
        s.register(&reg("machine-a/old")).unwrap();
        let id = s.send(&msg("machine-a/sender", "machine-a/old", "one")).unwrap();
        s.register(&reg("machine-a/new")).unwrap();
        s.migrate("machine-a/old", "machine-a/new").unwrap();
        s.ack("machine-a/old", &id).unwrap();
        assert_eq!(
            s.pending_for("machine-a/new").unwrap().len(),
            0,
            "an ack under the old name did not reach the mailbox it now belongs to"
        );
    }

    /// A successor that has never had a mailbox of its own must not force the predecessor's whole
    /// history to be redelivered. An absent cursor sorts as the empty string, which is the OLDEST
    /// possible position, so `min(from, to)` always chose the beginning and every already-acked
    /// message replayed - and a migrating session cannot tell a replay from something it missed.
    #[test]
    fn migrating_into_a_fresh_address_does_not_replay_already_acked_mail() {
        let s = store();
        s.register(&reg("machine-a/old")).unwrap();
        let id = s.send(&msg("machine-a/sender", "machine-a/old", "read and acked")).unwrap();
        s.ack("machine-a/old", &id).unwrap();
        let (pending, adopted) = s.migrate("machine-a/old", "machine-a/fresh").unwrap();
        assert_eq!(pending, 0, "the predecessor's acked mail was redelivered to the successor");
        assert_eq!(adopted, id, "adopted the beginning instead of the predecessor's position");
    }

    /// The exception to the rule above: if mail was already addressed to the successor's own name
    /// before the migration, the beginning is the only adoption that cannot strand it.
    #[test]
    fn a_successor_with_mail_of_its_own_still_adopts_the_beginning() {
        let s = store();
        s.register(&reg("machine-a/old")).unwrap();
        let id =
            s.send(&msg("machine-a/sender", "machine-a/old", "acked on the old name")).unwrap();
        s.ack("machine-a/old", &id).unwrap();
        s.send(&msg("machine-a/sender", "machine-a/fresh", "waiting under the new name")).unwrap();
        s.migrate("machine-a/old", "machine-a/fresh").unwrap();
        let subjects: Vec<String> =
            s.pending_for("machine-a/fresh").unwrap().into_iter().map(|m| m.subject).collect();
        assert!(
            subjects.contains(&"waiting under the new name".to_string()),
            "the successor's own unread mail was skipped: {subjects:?}"
        );
    }

    /// Migrating twice chains the aliases. Resolving only one level strands mail sent to the first
    /// name at the second, which by then has no session behind it.
    #[test]
    fn a_chain_of_migrations_still_delivers_to_the_final_mailbox() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.send(&msg("machine-a/sender", "machine-a/a", "for the first name")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        s.migrate("machine-a/a", "machine-a/b").unwrap();
        s.register(&reg("machine-a/c")).unwrap();
        s.migrate("machine-a/b", "machine-a/c").unwrap();
        let subjects: Vec<String> =
            s.pending_for("machine-a/c").unwrap().into_iter().map(|m| m.subject).collect();
        assert!(
            subjects.contains(&"for the first name".to_string()),
            "mail to the first name never reached the final mailbox: {subjects:?}"
        );
    }

    /// A cycle is operator error, not a reason to hang the broker. `migrate a -> b` followed by
    /// `migrate b -> a` must terminate rather than walk the alias table forever.
    #[test]
    fn a_circular_migration_terminates_instead_of_looping() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        s.register(&reg("machine-a/b")).unwrap();
        s.migrate("machine-a/a", "machine-a/b").unwrap();
        s.migrate("machine-a/b", "machine-a/a").unwrap();
        let _ = s.pending_for("machine-a/a").unwrap();
        let _ = s.names_for("machine-a/b").unwrap();
    }

    /// Retiring a name that is only an alias strands NOTHING: the alias goes on resolving and the
    /// mail goes on arriving at the mailbox that owns it. Reporting the successor's whole unread
    /// backlog as orphaned by that operation is the wrong-status-line failure this project treats
    /// as a bug - and worse, it points the operator at `orphans`, where none of it will appear,
    /// because an aliased name is still a known recipient.
    ///
    /// This is the cost of `pending_for` resolving aliases: every caller inherited the resolution,
    /// including the ones asking "what is lost if this registry row goes away".
    #[test]
    fn retiring_an_alias_reports_nothing_stranded_because_nothing_is() {
        let s = store();
        s.register(&reg("machine-a/old")).unwrap();
        s.register(&reg("machine-a/new")).unwrap();
        s.migrate("machine-a/old", "machine-a/new").unwrap();
        s.send(&msg("machine-a/sender", "machine-a/new", "unread by the mailbox")).unwrap();
        assert_eq!(s.pending_for("machine-a/new").unwrap().len(), 1, "precondition");

        let (existed, stranded) = s.retire("machine-a/old").unwrap();
        assert!(existed, "precondition: the alias had a registry row to retire");
        assert_eq!(stranded, 0, "retiring an alias was reported as stranding the mailbox's mail");
        assert_eq!(
            s.pending_for("machine-a/new").unwrap().len(),
            1,
            "and the mail itself must be untouched"
        );
    }

    /// The same mistake on the sweep path: an alias row must not become unprunable because the
    /// mailbox it points at is holding unread mail. That row carries nothing - deleting it leaves
    /// the alias resolving - so "still holds unread mail" is simply false of the thing being
    /// considered.
    #[test]
    fn an_alias_row_is_prunable_even_while_the_mailbox_holds_mail() {
        let s = store();
        s.ensure_registered("machine-a/old", "machine-a").unwrap();
        s.ensure_registered("machine-a/new", "machine-a").unwrap();
        s.migrate("machine-a/old", "machine-a/new").unwrap();
        s.send(&msg("machine-a/sender", "machine-a/new", "for the mailbox")).unwrap();

        let stale = s.stale_provisional("2999-01-01T00:00:00.000Z").unwrap();
        assert!(
            stale.contains(&"machine-a/old".to_string()),
            "the alias row was held back by mail that is not its own: {stale:?}"
        );
        assert!(
            !stale.contains(&"machine-a/new".to_string()),
            "the mailbox itself must still be protected: {stale:?}"
        );
    }

    // ---- subscribing is the strongest claim to an address ------------------

    /// A socket is the strongest claim there is, but `/sub` only ever `promote`d — an UPDATE, which
    /// does nothing when there is no row. So an address that subscribed without registering had no
    /// registry row and, worse, NO CURSOR: `pending_for` then read the empty string and replayed
    /// every historical message the address matched.
    ///
    /// That was a rare path while every address came from the SessionStart hook. It becomes the
    /// common one as soon as `watch` can bind a fallback name nobody registered.
    #[test]
    fn ensure_registered_creates_a_row_and_starts_its_cursor_at_the_head() {
        let s = store();
        s.register(&reg("machine-a/sender")).unwrap();
        s.send(&msg("machine-a/sender", "machine-a/*", "history")).unwrap();

        s.ensure_registered("machine-a/newcomer", "machine-a").unwrap();

        let addrs: Vec<String> = s.peers(true).unwrap().into_iter().map(|r| r.addr).collect();
        assert!(addrs.contains(&"machine-a/newcomer".to_string()), "no registry row: {addrs:?}");
        assert_eq!(
            s.pending_for("machine-a/newcomer").unwrap().len(),
            0,
            "a newly seen address was handed the whole history"
        );
    }

    /// It must never clobber a registration a real SessionStart hook wrote. `register` upserts every
    /// field, so calling it from the subscribe path with blank metadata would erase the repo and cwd
    /// of any address that reconnects — which is every address, on every reconnect.
    #[test]
    fn ensure_registered_never_overwrites_metadata_that_is_already_there() {
        let s = store();
        s.register(&reg("machine-a/known")).unwrap();
        s.ensure_registered("machine-a/known", "machine-a").unwrap();
        let row = s
            .peers(true)
            .unwrap()
            .into_iter()
            .find(|r| r.addr == "machine-a/known")
            .expect("row vanished");
        assert_eq!(row.repo, "homelab", "subscribing erased the repo");
        assert_eq!(row.cwd, "C:/x", "subscribing erased the cwd");
    }

    /// And it must not resurrect history for an address that already has a cursor: a returning
    /// session keeps its reading position, which is what makes its unread mail survive a crash.
    #[test]
    fn ensure_registered_leaves_an_existing_cursor_alone() {
        let s = store();
        s.register(&reg("machine-a/sender")).unwrap();
        s.register(&reg("machine-a/known")).unwrap();
        s.send(&msg("machine-a/sender", "machine-a/known", "unread")).unwrap();
        assert_eq!(s.pending_for("machine-a/known").unwrap().len(), 1, "precondition");

        s.ensure_registered("machine-a/known", "machine-a").unwrap();
        assert_eq!(
            s.pending_for("machine-a/known").unwrap().len(),
            1,
            "subscribing moved a returning address's cursor and ate its unread mail"
        );
    }

    // ---- ack must not accept something that is not an id -------------------

    /// A malformed ack does not "skip a few messages" — IT KILLS THE MAILBOX PERMANENTLY.
    ///
    /// Reported from a live session whose id extraction (`grep "^id"`) matched a line of prose in a
    /// message BODY, so `ack` was handed an English sentence. Every real id begins with a digit, and
    /// almost any prose sorts above a digit, so the cursor lands beyond every id that can ever be
    /// minted — and `pending_for` compares `id > cursor`. Nothing matches again. Ever.
    ///
    /// The reporter checked and believed they had got away with it because nothing unread was in
    /// range at the time. This test exists because that was luck about the past, not about the
    /// future: the damage is to every message the address has not yet been sent.
    #[test]
    fn an_ack_with_prose_instead_of_an_id_does_not_silence_the_mailbox_forever() {
        let s = store();
        s.register(&reg("machine-a/sender")).unwrap();
        s.register(&reg("machine-a/victim")).unwrap();

        // Exactly the shape the reporter hit: a sentence lifted out of a message body.
        let junk = "id the usual way and seeing the confirmation still reach me.";
        let _ = s.ack("machine-a/victim", junk);

        // Mail sent AFTER the bad ack must still be delivered. This is the assertion that matters:
        // it is about the future of the mailbox, not about what happened to be unread at the time.
        s.send(&msg("machine-a/sender", "machine-a/victim", "sent after the bad ack")).unwrap();
        let pending = s.pending_for("machine-a/victim").unwrap();
        assert_eq!(
            pending.len(),
            1,
            "a malformed ack silenced the mailbox for every future message, not just past ones"
        );
    }

    /// And it must say so rather than reporting success, because a silent no-op is how the reporter
    /// came to believe the ack had worked.
    #[test]
    fn a_malformed_ack_is_refused_loudly() {
        let s = store();
        s.register(&reg("machine-a/victim")).unwrap();
        assert!(
            s.ack("machine-a/victim", "not-an-id").is_err(),
            "a malformed ack reported success"
        );
    }

    /// A real id must still be accepted — the guard is worthless if it also rejects the valid case.
    #[test]
    fn a_real_id_is_still_accepted() {
        let s = store();
        s.register(&reg("machine-a/sender")).unwrap();
        s.register(&reg("machine-a/victim")).unwrap();
        let id = s.send(&msg("machine-a/sender", "machine-a/victim", "one")).unwrap();
        s.ack("machine-a/victim", &id).unwrap();
        assert_eq!(s.pending_for("machine-a/victim").unwrap().len(), 0);
    }

    /// The empty string is the other way a lookup failure arrives — an unset shell variable. It must
    /// not be mistaken for "ack nothing", which is what it looks like, nor accepted as a cursor.
    #[test]
    fn an_empty_ack_is_refused_rather_than_treated_as_a_cursor() {
        let s = store();
        s.register(&reg("machine-a/victim")).unwrap();
        assert!(s.ack("machine-a/victim", "").is_err(), "an empty id was accepted");
    }

    #[test]
    fn the_id_shape_check_accepts_real_ids_and_rejects_near_misses() {
        assert!(is_message_id("20260906T093128443-000000365"));
        assert!(!is_message_id("20260906T093128443-00000036"), "wrong counter width accepted");
        assert!(!is_message_id("20260906X093128443-000000365"), "wrong separator accepted");
        assert!(!is_message_id("20260906T093128443_000000365"), "wrong dash accepted");
        assert!(!is_message_id(" 20260906T093128443-000000365"), "leading space accepted");
        assert!(!is_message_id("2026090aT093128443-000000365"), "non-digit accepted");
    }

    /// Acking a name nothing answers to used to report success and create a cursor for a mailbox
    /// that does not exist. The damage is not the stray row — it is the confirmation. A session
    /// that mistypes its own address is told the ack worked, so it stops looking, while its real
    /// mailbox keeps every message unacked and replays the lot on every reconnect.
    #[test]
    fn acking_an_address_nothing_answers_to_is_refused_rather_than_confirmed() {
        let s = store();
        s.register(&reg("machine-a/tools")).unwrap();

        let err = s.ack("machine-a/tool", "20260906T093128443-000000365").unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("machine-a/tool"),
            "the refusal did not name the address that does not exist: {msg}"
        );
        assert!(
            s.ack("machine-a/tools", "20260906T093128443-000000365").is_ok(),
            "the real address was refused too"
        );
    }

    /// The check must resolve aliases, not just look for a registry row under the name given. A
    /// migrated-away address is exactly the case where acking the OLD name is legitimate — that is
    /// what the alias is for — so a naive existence check would break migration.
    #[test]
    fn acking_a_migrated_addresss_old_name_still_works() {
        let s = store();
        s.register(&reg("machine-a/old")).unwrap();
        s.register(&reg("machine-a/new")).unwrap();
        s.migrate("machine-a/old", "machine-a/new").unwrap();

        assert!(
            s.ack("machine-a/old", "20260906T093128443-000000365").is_ok(),
            "acking an alias of a live mailbox was refused"
        );
    }
}

#[cfg(test)]
mod timer_tests {
    //! Timers (Phase 11 piece C): a message held until a time, then delivered like any other.
    use super::*;
    use time::Duration as D;

    fn store() -> Store {
        Store::open(":memory:").unwrap()
    }

    fn reg(addr: &str) -> Registration {
        Registration {
            addr: addr.into(),
            session_id: format!("sess-{addr}"),
            machine: "machine-a".into(),
            repo: "r".into(),
            cwd: "C:/x".into(),
            pid: 1,
            version: "9.9.9-test".into(),
        }
    }

    fn msg(from: &str, to: &str, kind: &str, subject: &str) -> NewMessage {
        NewMessage {
            from: from.into(),
            to: to.into(),
            kind: kind.into(),
            subject: subject.into(),
            body: "b".into(),
            reply_to: String::new(),
        }
    }

    fn now() -> time::OffsetDateTime {
        time::OffsetDateTime::now_utc()
    }

    #[test]
    fn a_timer_is_not_mail_until_it_comes_due() {
        let s = store();
        s.register(&reg("machine-a/b")).unwrap();
        let t = now();
        s.set_timer(&msg("machine-a/a", "machine-a/b", "request", "later"), &ts_of(t + D::hours(1)), t).unwrap();
        assert!(s.pending_for("machine-a/b").unwrap().is_empty(), "held, not pending");
        assert!(s.fire_due(t + D::minutes(30)).unwrap().is_empty(), "not due yet");
        let fired = s.fire_due(t + D::hours(1)).unwrap();
        assert_eq!(fired.len(), 1);
        let got = s.pending_for("machine-a/b").unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!((got[0].kind.as_str(), got[0].subject.as_str()), ("request", "later"));
        assert!(s.fire_due(t + D::hours(2)).unwrap().is_empty(), "fired once only");
        assert!(s.timers_for("machine-a/a").unwrap().is_empty(), "no longer held");
    }

    #[test]
    fn acking_a_later_message_does_not_ack_away_a_held_timer() {
        // The reason held messages live outside `messages`: a cursor means "everything up to here".
        let s = store();
        s.register(&reg("machine-a/b")).unwrap();
        let t = now();
        s.set_timer(&msg("machine-a/a", "machine-a/b", "timer", "held"), &ts_of(t + D::hours(1)), t).unwrap();
        let later = s.send(&msg("machine-a/a", "machine-a/b", "fyi", "sent after the timer was set")).unwrap();
        s.ack("machine-a/b", &later).unwrap();
        s.fire_due(t + D::hours(1)).unwrap();
        let got = s.pending_for("machine-a/b").unwrap();
        assert_eq!(got.len(), 1, "the timer arrives after the ack: {got:?}");
        assert_eq!(got[0].subject, "held");
    }

    #[test]
    fn a_reminder_reaches_the_address_that_set_it() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        let t = now();
        s.set_timer(&msg("machine-a/a", "machine-a/a", "timer", "check the scraper"), &ts_of(t), t).unwrap();
        s.fire_due(t).unwrap();
        assert_eq!(s.pending_for("machine-a/a").unwrap().len(), 1);
    }

    #[test]
    fn an_ordinary_message_to_oneself_is_delivered_and_a_broadcast_is_not() {
        let s = store();
        s.register(&reg("machine-a/a")).unwrap();
        let id = s.send(&msg("machine-a/a", "machine-a/a", "fyi", "echo")).unwrap();
        s.send(&msg("machine-a/a", "machine-a/*", "fyi", "to everyone")).unwrap();
        let got: Vec<String> = s.pending_for("machine-a/a").unwrap().into_iter().map(|m| m.id).collect();
        assert_eq!(got, [id]);
    }

    #[test]
    fn timers_fire_in_due_order_with_ids_above_every_stored_message() {
        let s = store();
        s.register(&reg("machine-a/b")).unwrap();
        let t = now();
        s.set_timer(&msg("machine-a/a", "machine-a/b", "timer", "second"), &ts_of(t + D::seconds(2)), t).unwrap();
        s.set_timer(&msg("machine-a/a", "machine-a/b", "timer", "first"), &ts_of(t + D::seconds(1)), t).unwrap();
        let newest = s.send(&msg("machine-a/a", "machine-a/b", "fyi", "now")).unwrap();
        let fired = s.fire_due(t + D::seconds(5)).unwrap();
        assert_eq!(fired.iter().map(|m| m.subject.as_str()).collect::<Vec<_>>(), ["first", "second"]);
        assert!(fired[0].id > newest && fired[1].id > fired[0].id);
    }

    #[test]
    fn only_the_setter_can_cancel_a_timer() {
        let s = store();
        let t = now();
        let id = s.set_timer(&msg("machine-a/a", "machine-a/b", "timer", "x"), &ts_of(t + D::hours(1)), t).unwrap();
        assert!(!s.cancel_timer(&id, "machine-a/b").unwrap());
        assert!(s.cancel_timer(&id, "machine-a/a").unwrap());
        assert!(s.fire_due(t + D::hours(2)).unwrap().is_empty());
    }

    #[test]
    fn a_timer_id_cannot_be_acked_and_the_refusal_names_the_cancel() {
        let s = store();
        let t = now();
        let id = s.set_timer(&msg("machine-a/a", "machine-a/b", "timer", "x"), &ts_of(t + D::hours(1)), t).unwrap();
        assert!(is_timer_id(&id) && !is_message_id(&id), "{id}");
        let why = cursor_refusal("machine-a/b", &id).expect("refused");
        assert!(why.contains("--cancel") && why.contains(&id), "{why}");
    }

    #[test]
    fn timers_are_listed_for_their_setter_and_their_recipient() {
        let s = store();
        let t = now();
        s.set_timer(&msg("machine-a/a", "machine-a/b", "timer", "x"), &ts_of(t + D::hours(1)), t).unwrap();
        assert_eq!(s.timers_for("machine-a/a").unwrap().len(), 1);
        assert_eq!(s.timers_for("machine-a/b").unwrap().len(), 1);
        assert!(s.timers_for("machine-a/c").unwrap().is_empty());
    }

    #[test]
    fn an_address_with_only_a_held_timer_is_not_swept() {
        let s = store();
        let t = now();
        s.set_timer(&msg("machine-a/a", "machine-a/b", "timer", "x"), &ts_of(t + D::hours(1)), t).unwrap();
        assert!(s.has_traffic("machine-a/a").unwrap());
        assert!(s.has_traffic("machine-a/b").unwrap());
        s.register(&reg("machine-a/b")).unwrap();
        assert_eq!(s.retire("machine-a/b").unwrap(), (true, 1), "the held timer is reported as stranded");
    }

    #[test]
    fn the_due_time_has_the_ts_shape_so_text_order_is_time_order() {
        let t = time::macros::datetime!(2026-11-16 09:05:03.007 UTC);
        assert_eq!(ts_of(t), "2026-11-16T09:05:03.007Z");
        assert!(ts_of(t) < ts_of(t + D::milliseconds(1)));
    }
}
