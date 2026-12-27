//! The local outbox: a message the broker could not take, saved on this machine until it can.
//!
//! One JSON file per message in `outbox/` beside the client's config, named so that names sort in
//! the order written. `attempt` is how a holdable send is made: it delivers what is held first, so a
//! new message never overtakes an older one, then tries its own, and says when to `hold` it. The
//! relay calls `drain` on a timer for the same delivery.
//!
//! What makes a second copy impossible is the repeat key every such send carries from its first
//! attempt: a send that timed out may have been stored. The lock only keeps two deliverers from
//! doing the same work at once, and the operating system releases it when its holder dies.
//!
//! No token and no signing key is ever written here, which is why a signed send is not held.

use crate::client::{sent_id, Client, ClientError};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// How often the relay tries to deliver what is held.
const EVERY: Duration = Duration::from_secs(30);

fn env_ms(name: &str, default: Duration) -> Duration {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).map(Duration::from_millis).unwrap_or(default)
}

/// The deadline of a send and of a delivery. `AMB_SEND_TIMEOUT_MS` shortens it for tests.
pub fn request_timeout() -> Duration {
    env_ms("AMB_SEND_TIMEOUT_MS", crate::client::DEFAULT_TIMEOUT)
}

/// `AMB_OUTBOX_EVERY_MS` shortens the relay's interval for tests.
pub fn relay_every() -> Duration {
    env_ms("AMB_OUTBOX_EVERY_MS", EVERY)
}

/// A message as it will be sent.
#[derive(Serialize, Deserialize, Clone)]
pub struct Draft {
    pub from: String,
    pub to: String,
    pub kind: String,
    pub subject: String,
    pub body: String,
    pub reply_to: String,
    pub receipt: bool,
    /// The repeat key every attempt carries.
    pub key: String,
    /// The caller's own key (`--key`): its content must stay identical, and a conflict on it is a
    /// real one. A key made here has neither duty.
    pub own_key: bool,
}

/// A held message, as its file holds it.
#[derive(Serialize, Deserialize)]
pub struct Held {
    /// The only broker it may be delivered to.
    pub url: String,
    /// When it was held, UTC.
    pub written: String,
    /// Why it was refused, once it has been.
    #[serde(default)]
    pub refused: Option<String>,
    #[serde(flatten)]
    pub draft: Draft,
}

/// A key for a send the caller gave none: 16 random bytes.
pub fn new_key() -> String {
    format!("amb-{}", random_hex::<16>())
}

fn random_hex<const N: usize>() -> String {
    let mut b = [0u8; N];
    // Without the system's random source there is no safe key, and nothing else here would work.
    getrandom::fill(&mut b).expect("the system's random source failed");
    crate::sign::to_hex(&b)
}

/// What became of a delivery run.
pub enum Drained {
    /// Nothing is left for this broker.
    Done,
    /// Another process is delivering.
    Busy,
    /// The broker answered that it cannot take mail just now (429, a 5xx that is no gateway's).
    Later,
    /// The broker was not reached: making another request would only spend another deadline.
    Down(String),
    /// The broker refused the token (401): that says nothing about any message, so all are kept.
    Unauthorized(String),
}

/// What became of one holdable send.
pub enum Attempt {
    /// The broker answered `/send`; `client::sent_id` reads the reply.
    Sent(Value),
    /// Save it with `hold`: the string says why.
    Hold(String),
    /// Today's failure: nothing is to be saved.
    Fail(ClientError),
}

/// Messages with the file name each is under.
pub type Named = Vec<(String, Held)>;

/// What `outbox` shows.
pub struct Listing {
    pub held: Named,
    pub refused: Named,
    /// Files that hold no message this build can read, by name, with the reason. Never delivered.
    pub unreadable: Vec<(String, String)>,
}

/// The outbox as one broker sees it.
pub struct Outbox {
    dir: PathBuf,
    url: String,
}

impl Outbox {
    /// This machine's outbox, for the broker at `url`. Creates nothing.
    pub fn new(url: &str) -> Outbox {
        let dir = crate::hook::config_path().with_file_name("outbox");
        Outbox { dir, url: url.trim_end_matches('/').to_string() }
    }

    fn refused_dir(&self) -> PathBuf {
        self.dir.join("refused")
    }

    /// The held files for this broker, oldest first. A file that cannot be read is skipped, and
    /// `list` shows it.
    fn waiting(&self) -> Vec<(PathBuf, Held)> {
        read_dir(&self.dir).into_iter().filter(|(_, h)| h.url == self.url).collect()
    }

    /// Whether mail from `from` is still waiting for this broker.
    pub fn waiting_from(&self, from: &str) -> bool {
        self.waiting().iter().any(|(_, h)| h.draft.from == from)
    }

    /// Everything in this machine's outbox, for every broker.
    pub fn list() -> Listing {
        let o = Outbox::new("");
        let mut listing = Listing { held: Vec::new(), refused: Vec::new(), unreadable: Vec::new() };
        for (dir, list) in [(o.dir.clone(), &mut listing.held), (o.refused_dir(), &mut listing.refused)] {
            for (path, read) in entries(&dir) {
                match read {
                    Ok(h) => list.push((stem(&path), h)),
                    Err(why) => listing.unreadable.push((file_name(&path), why)),
                }
            }
        }
        listing
    }

    /// Remove the message `id`: what `send` printed, its key, or its file's name, which is all an
    /// unreadable one has.
    pub fn drop_one(id: &str) -> Result<bool, String> {
        let o = Outbox::new("");
        let mut found = false;
        for (path, read) in entries(&o.dir).into_iter().chain(entries(&o.refused_dir())) {
            let by_key = read.is_ok_and(|h| id == h.draft.key || id.strip_prefix("held-") == Some(h.draft.key.as_str()));
            if by_key || id == stem(&path) || id == file_name(&path) {
                std::fs::remove_file(&path).map_err(|e| format!("cannot remove {}: {e}", path.display()))?;
                found = true;
            }
        }
        Ok(found)
    }

    /// Save `draft`, and return what `send` prints for it. A key made here also gets a last line in
    /// the body saying when it was written, so an old request does not read as a fresh one. If the
    /// first attempt was stored after all, the changed body conflicts under the same key, which
    /// `drain` reads as delivered.
    pub fn hold(&self, draft: &Draft) -> Result<String, String> {
        let now = time::OffsetDateTime::now_utc();
        let written = format!(
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02} UTC",
            now.year(),
            u8::from(now.month()),
            now.day(),
            now.hour(),
            now.minute(),
            now.second()
        );
        let mut draft = draft.clone();
        if !draft.own_key {
            draft.body = format!(
                "{}\n\n(Written at {written} and held on the sending machine because the bus was down.)",
                draft.body.trim_end_matches('\n')
            );
        }
        let id = format!("held-{}", draft.key);
        let held = Held { url: self.url.clone(), written, refused: None, draft };
        private_dir(&self.dir).map_err(|e| format!("cannot make {}: {e}", self.dir.display()))?;
        // Later than every name already there, so a clock that stepped back cannot reorder them.
        let last = read_dir(&self.dir)
            .last()
            .and_then(|(p, _)| stem(p).split('-').next()?.parse::<i128>().ok())
            .unwrap_or(0);
        let stamp = now.unix_timestamp_nanos().max(last + 1);
        let path = self.dir.join(format!("{stamp:024}-{}.json", random_hex::<4>()));
        write_atomically(&path, &held).map_err(|e| format!("cannot write {}: {e}", path.display()))?;
        Ok(id)
    }

    /// Make one holdable send, behind whatever is already held. `client` must hold no signing key.
    pub fn attempt(&self, client: &Client, d: &Draft) -> Attempt {
        match self.drain(client) {
            Drained::Down(why) => return Attempt::Hold(why),
            // Held behind the others it would report success for as long as the token is wrong.
            Drained::Unauthorized(body) => return Attempt::Fail(ClientError::Status(401, body)),
            Drained::Done | Drained::Busy | Drained::Later => {}
        }
        if self.waiting_from(&d.from) {
            return Attempt::Hold(format!("earlier mail from {} is still waiting to go first", d.from));
        }
        let r = client.send_reply(
            &d.from,
            &d.to,
            &d.kind,
            &d.subject,
            &d.body,
            &d.reply_to,
            d.receipt,
            Some(&d.key),
        );
        match r {
            Ok(v) => {
                self.learn_keys(&v);
                Attempt::Sent(v)
            }
            // A broker that ignores keys may have stored a send whose answer never came, and would
            // store the held copy as well.
            Err(e) if e.maybe_stored() && self.keyless() => Attempt::Fail(ClientError::Http(format!(
                "{e}. Not held: this broker takes no repeat key, so a second send could store a \
                 second copy; check whether it arrived before sending it again"
            ))),
            Err(e) if e.unreached() => Attempt::Hold(e.to_string()),
            Err(e) => Attempt::Fail(e),
        }
    }

    /// Whether the last reply from this broker showed that it ignores repeat keys.
    fn keyless(&self) -> bool {
        std::fs::read_to_string(self.dir.join("keyless"))
            .is_ok_and(|s| s.lines().any(|l| l == self.url))
    }

    /// Remember whether this broker honours repeat keys, which only its reply to a keyed send says.
    /// Writes only when what is remembered changes.
    fn learn_keys(&self, reply: &Value) {
        let ignores = reply.get("key").and_then(|x| x.as_bool()) != Some(true);
        if ignores == self.keyless() {
            return;
        }
        let path = self.dir.join("keyless");
        let old = std::fs::read_to_string(&path).unwrap_or_default();
        let mut lines: Vec<&str> = old.lines().filter(|l| *l != self.url).collect();
        if ignores {
            lines.push(&self.url);
        }
        // Losing this costs at most a duplicate after a timeout on an old broker: not worth failing
        // a send over.
        let _ = private_dir(&self.dir).and_then(|_| std::fs::write(&path, lines.join("\n")));
    }

    /// Deliver what is held for this broker, oldest first, until it is gone or the broker cannot
    /// take more.
    pub fn drain(&self, client: &Client) -> Drained {
        if self.waiting().is_empty() {
            return Drained::Done;
        }
        let lock = private_file(&self.dir.join("lock"), false).and_then(|f| {
            f.try_lock().map(|_| f).map_err(std::io::Error::from)
        });
        let _lock = match lock {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Drained::Busy,
            Err(e) => {
                eprintln!("agent-msg-bus: outbox: cannot lock {}: {e}", self.dir.display());
                return Drained::Busy;
            }
        };
        let mut sent = 0;
        // Listed again each round: a send that found the lock taken has added to the end.
        let end = loop {
            let Some((path, held)) = self.waiting().into_iter().next() else { break Drained::Done };
            match self.deliver(client, &path, held) {
                Ok(delivered) => sent += delivered as usize,
                Err(stop) => break stop,
            }
        };
        if sent > 0 {
            eprintln!("agent-msg-bus: outbox: delivered {sent} held message(s)");
        }
        end
    }

    /// One held message. `Ok(true)` delivered, `Ok(false)` set aside as refused, `Err` stop here and
    /// keep it.
    fn deliver(&self, client: &Client, path: &Path, held: Held) -> Result<bool, Drained> {
        let d = &held.draft;
        let r = client.send_reply(
            &d.from,
            &d.to,
            &d.kind,
            &d.subject,
            &d.body,
            &d.reply_to,
            d.receipt,
            Some(&d.key),
        );
        let why = match r {
            Ok(v) => {
                self.learn_keys(&v);
                // The key's absence is no failure here: the message is stored.
                match sent_id(&d.to, d.receipt, false, &v) {
                    Ok(_) => return remove(path).map(|_| true),
                    Err(e) => e.to_string(),
                }
            }
            // Our own key with other content: the first attempt was stored, without the line.
            Err(ClientError::Status(409, b)) if !d.own_key && b.contains("this key was already used") => {
                return remove(path).map(|_| true);
            }
            Err(ClientError::Status(401, b)) => return Err(Drained::Unauthorized(b)),
            Err(e) if e.unreached() => return Err(Drained::Down(e.to_string())),
            Err(ClientError::Status(c, _)) if c == 429 || c >= 500 => return Err(Drained::Later),
            Err(e) => e.to_string(),
        };
        self.refuse(client, path, held, why).map(|_| false)
    }

    /// Set a refused message aside and tell its sender, by mail from its own address to itself. The
    /// notice goes first, so a broker that drops in between costs a retry and not the news; its key
    /// comes from the file's name, so the retry cannot post it twice. It is never held itself.
    fn refuse(&self, client: &Client, path: &Path, mut held: Held, why: String) -> Result<(), Drained> {
        let d = &held.draft;
        eprintln!("agent-msg-bus: outbox: {} -> {} `{}` was refused: {why}", d.from, d.to, d.subject);
        let body = format!(
            "A message held while the bus was down was refused when it was delivered, and will not be \
             sent again.\n\nReason: {why}\nTo: {}\nSubject: {}\nWritten: {}\n\n`agent-msg-bus outbox` on \
             the sending machine lists it.",
            d.to, d.subject, held.written
        );
        let subject = format!("held message refused: {}", d.subject);
        let key = format!("refused-{}", stem(path));
        match client.send_reply(&d.from, &d.from, "fyi", &subject, &body, "", false, Some(&key)) {
            Ok(_) => {}
            Err(ClientError::Status(401, b)) => return Err(Drained::Unauthorized(b)),
            Err(e) if e.unreached() => return Err(Drained::Down(e.to_string())),
            Err(ClientError::Status(c, _)) if c == 429 || c >= 500 => return Err(Drained::Later),
            Err(e) => eprintln!("agent-msg-bus: outbox: {} could not be told: {e}", d.from),
        }
        held.refused = Some(why);
        let to = self.refused_dir();
        let moved = private_dir(&to)
            .and_then(|_| write_atomically(&to.join(format!("{}.json", stem(path))), &held));
        match moved {
            Ok(()) => remove(path),
            Err(e) => {
                eprintln!("agent-msg-bus: outbox: cannot set {} aside: {e}", path.display());
                Err(Drained::Later)
            }
        }
    }
}

/// A delivered file that cannot be removed stops the run, which would otherwise send it for ever.
fn remove(path: &Path) -> Result<(), Drained> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => {
            eprintln!("agent-msg-bus: outbox: cannot remove {}: {e}", path.display());
            Err(Drained::Later)
        }
    }
}

fn stem(p: &Path) -> String {
    p.file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default()
}

fn file_name(p: &Path) -> String {
    p.file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default()
}

/// Every message file in `dir`, in name order, with its message or why it has none.
fn entries(dir: &Path) -> Vec<(PathBuf, Result<Held, String>)> {
    let Ok(found) = std::fs::read_dir(dir) else { return Vec::new() };
    let mut paths: Vec<PathBuf> = found
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    paths.sort();
    paths
        .into_iter()
        .filter_map(|p| match std::fs::read(&p) {
            // Delivered or dropped since it was listed.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => Some((p, Err(e.to_string()))),
            Ok(bytes) => Some((p, serde_json::from_slice(&bytes).map_err(|e| e.to_string()))),
        })
        .collect()
}

/// The messages in `dir` that can be read, in name order.
fn read_dir(dir: &Path) -> Vec<(PathBuf, Held)> {
    entries(dir).into_iter().filter_map(|(p, read)| Some((p, read.ok()?))).collect()
}

fn private_dir(dir: &Path) -> std::io::Result<()> {
    let mut b = std::fs::DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        b.mode(0o700);
    }
    b.create(dir)
}

fn private_file(path: &Path, truncate: bool) -> std::io::Result<std::fs::File> {
    let mut o = std::fs::OpenOptions::new();
    o.write(true).create(true).truncate(truncate);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.mode(0o600);
    }
    o.open(path)
}

/// Written beside and renamed into place, so a reader sees a whole message or none.
fn write_atomically(path: &Path, held: &Held) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = private_file(&tmp, true)?;
    f.write_all(&serde_json::to_vec_pretty(held)?)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, path)
}
