//! Update from the latest GitHub release, and the once-per-6-hours gate that lets the session-start
//! hook trigger it without ever waiting for it.
//!
//! **What this is not.** It does not swap anything itself: it fetches a release asset into a temp
//! folder beside the installed binary, checks it, and hands it to `update::plan` / `update::apply`,
//! the same rename-aside swap every other source uses. Nothing running is killed.
//!
//! **Every refusal is a normal outcome.** The caller is a detached background process started by a
//! session, so it never has a person to tell; it says what it did on stdout and exits 0.
//!
//! **Trust.** The downloaded binary is installed only if (1) it hashes to the release's own
//! `.sha256` asset, (2) it runs and reports exactly the release tag as its version, (3) the tag
//! is newer than what is installed, and (4) `crate::provenance` proves the release tag is signed
//! by the owner's pinned key and the binary carries a GitHub build attestation from this
//! repository's release workflow for that tag's commit. (1) catches a damaged or truncated
//! download and (2) a wrong asset under a right tag; neither defends against a compromised release,
//! which the hash shares a host with. (4) does: an attacker must hold the owner's signing key AND
//! run the workflow. HTTPS verifies certificates against the public roots (`crate::tls`); plain
//! `http` is accepted only for a loopback address, which is what the tests' fake API is.

use crate::provenance::Stop;
use crate::update::{apply, plan, tidy, version_of, version_triple, KEEP_OLD};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The repository `self-update` reads releases from when the config does not name another.
pub const DEFAULT_REPO: &str = "AlonRR/agent-msg-bus";
const DEFAULT_API: &str = "https://api.github.com";
/// The least time between two automatic attempts on one machine. The unauthenticated GitHub API
/// allows 60 requests an hour per address; this is one request per 6 hours per machine.
pub const INTERVAL: Duration = Duration::from_secs(6 * 3600);
/// A lock older than this was left by a process that died: no update takes this long.
const LOCK_STALE: Duration = Duration::from_secs(15 * 60);
/// Larger than any release binary by an order of magnitude; a stream longer than this is not one.
const MAX_DOWNLOAD: u64 = 256 * 1024 * 1024;

pub const STAMP_FILE: &str = "auto-update.stamp";
pub const LOCK_FILE: &str = "auto-update.lock";

/// The GitHub API root. `AMB_GITHUB_API` replaces it **for tests only**: nothing else sets it.
pub fn api_base() -> String {
    std::env::var("AMB_GITHUB_API")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_API.to_string())
}

/// The release asset built for this platform, or `None` where the project publishes none.
pub fn platform_asset() -> Option<&'static str> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("windows", "x86_64") => Some("agent-msg-bus-windows-x86_64.exe"),
        ("linux", "x86_64") => Some("agent-msg-bus-linux-x86_64"),
        _ => None,
    }
}

/// The config file as plain JSON, readable even when it lacks the keys `hook::Config` requires: an
/// opt-out written into an otherwise empty file has to count.
fn raw_config() -> Option<serde_json::Value> {
    let raw = std::fs::read_to_string(crate::hook::config_path()).ok()?;
    serde_json::from_str(&raw).ok()
}

/// A string value from the config file, by key (`update_signers`, ...).
pub fn config_value(key: &str) -> Option<String> {
    raw_config().and_then(|c| c.get(key).and_then(|v| v.as_str()).map(str::to_string))
}

fn falsey(s: &str) -> bool {
    matches!(s.trim().to_ascii_lowercase().as_str(), "0" | "false" | "off" | "no")
}

/// Whether automatic updating is on. **On unless switched off**: `AMB_AUTO_UPDATE=0` (or `false`,
/// `off`, `no`) or `"auto_update": false` in the config file. It governs the GitHub source and the
/// hook's trigger; a source the machine was explicitly given (`--from`, `AMB_UPDATE_SOURCE`,
/// `update_source`) is run by a boot task by name and is not an "automatic" choice.
pub fn enabled() -> bool {
    if std::env::var("AMB_AUTO_UPDATE").map(|v| falsey(&v)).unwrap_or(false) {
        return false;
    }
    !matches!(raw_config().and_then(|c| c.get("auto_update").and_then(|v| v.as_bool())), Some(false))
}

/// `owner/name` of the repository to read releases from.
pub fn repo() -> String {
    let named = raw_config()
        .and_then(|c| c.get("update_repo").and_then(|v| v.as_str()).map(str::to_string))
        .unwrap_or_default();
    let ok = |s: &str| {
        let mut parts = s.split('/');
        let part = |p: Option<&str>| {
            p.is_some_and(|p| {
                !p.is_empty() && p.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
            })
        };
        part(parts.next()) && part(parts.next()) && parts.next().is_none()
    };
    if ok(&named) {
        named
    } else {
        DEFAULT_REPO.to_string()
    }
}

/// Where the installed binary is: `AMB_INSTALLED_BINARY` (tests, and a machine with a non-standard
/// install), else the platform's installer location.
pub fn installed_path() -> PathBuf {
    match std::env::var("AMB_INSTALLED_BINARY").ok().filter(|s| !s.trim().is_empty()) {
        Some(p) => PathBuf::from(p),
        None => crate::update::default_install_path(),
    }
}

// ---- the 6-hour stamp and the lock ---------------------------------------------------------------

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// Whether an attempt is due in `dir` (the install folder): no stamp, an unreadable one, one from
/// the future (a clock set back), or one at least `INTERVAL` old.
pub fn due(dir: &Path) -> bool {
    due_at(dir, now_secs())
}

pub fn due_at(dir: &Path, now: u64) -> bool {
    let Some(then) =
        std::fs::read_to_string(dir.join(STAMP_FILE)).ok().and_then(|s| s.trim().parse::<u64>().ok())
    else {
        return true;
    };
    then > now || now - then >= INTERVAL.as_secs()
}

/// Record an attempt now. Written at the START of an attempt, so one that fails (offline, rate
/// limited) still counts and a dead network is not retried by every session that starts.
pub fn mark(dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    std::fs::write(dir.join(STAMP_FILE), now_secs().to_string())
}

/// The lock file, removed when this is dropped.
pub struct Lock(PathBuf);

impl Drop for Lock {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Take the lock in `dir`, or `None` when another process holds it. `create_new` is the atomic
/// step: of two sessions starting together exactly one creates the file. A lock older than
/// `LOCK_STALE` belongs to a dead process and is taken over.
pub fn try_lock(dir: &Path) -> Option<Lock> {
    std::fs::create_dir_all(dir).ok()?;
    let path = dir.join(LOCK_FILE);
    for _ in 0..2 {
        match std::fs::OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(mut f) => {
                let _ = std::io::Write::write_all(&mut f, std::process::id().to_string().as_bytes());
                return Some(Lock(path));
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let age = std::fs::metadata(&path)
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|t| SystemTime::now().duration_since(t).ok());
                match age {
                    Some(a) if a > LOCK_STALE => {
                        let _ = std::fs::remove_file(&path);
                    }
                    _ => return None,
                }
            }
            Err(_) => return None,
        }
    }
    None
}

// ---- the log ---------------------------------------------------------------------------------------

pub const LOG_FILE: &str = "self-update.log";
/// The log keeps this many lines; older ones are dropped as new ones are added.
pub const LOG_KEEP: usize = 200;
/// A held-back or failed last line is shown by `whoami` for this long.
pub const SHOW_FOR: Duration = Duration::from_secs(7 * 24 * 3600);

fn utc(at: time::OffsetDateTime) -> String {
    at.format(&time::format_description::well_known::Rfc3339).unwrap_or_default()
}

/// The log outcome for a "nothing happened" answer: `up to date`, the first sentence of a hold-back
/// (`held back: broker reports A, build needs B.0`), else `skipped: <reason>`.
pub fn classify_nothing(why: &str) -> String {
    if why.starts_with("already on") {
        return "up to date".into();
    }
    if why.starts_with("held back") {
        return why.split(". ").next().unwrap_or(why).trim_end_matches('.').to_string();
    }
    format!("skipped: {}", why.trim_end_matches('.'))
}

/// Append one line (`<UTC time> | <outcome> | <source>`) to the log in `dir`, keeping the last
/// `LOG_KEEP`. Best effort: a log that cannot be written must not matter to the update.
pub fn append_log(dir: &Path, source: &str, outcome: &str) {
    append_log_at(dir, time::OffsetDateTime::now_utc(), source, outcome)
}

pub fn append_log_at(dir: &Path, at: time::OffsetDateTime, source: &str, outcome: &str) {
    let one = |s: &str| s.replace(['\r', '\n'], " ");
    let line = format!("{} | {} | {}", utc(at), one(outcome), one(source));
    let path = dir.join(LOG_FILE);
    let mut lines: Vec<String> = std::fs::read_to_string(&path)
        .map(|s| s.lines().map(str::to_string).collect())
        .unwrap_or_default();
    lines.push(line);
    let from = lines.len().saturating_sub(LOG_KEEP);
    let _ = std::fs::create_dir_all(dir);
    let _ = std::fs::write(&path, lines[from..].join("\n") + "\n");
}

/// The last log line, when it is under `SHOW_FOR` old and records a held-back or failed attempt:
/// what `whoami` shows a session. An old one, a success or a skip is not worth a session's attention.
pub fn recent_problem(dir: &Path) -> Option<String> {
    recent_problem_at(dir, time::OffsetDateTime::now_utc())
}

pub fn recent_problem_at(dir: &Path, now: time::OffsetDateTime) -> Option<String> {
    let text = std::fs::read_to_string(dir.join(LOG_FILE)).ok()?;
    let last = text.lines().rev().find(|l| !l.trim().is_empty())?;
    let mut parts = last.splitn(3, " | ");
    let when = time::OffsetDateTime::parse(parts.next()?, &time::format_description::well_known::Rfc3339).ok()?;
    let outcome = parts.next()?;
    let age = now - when;
    let fresh = age >= time::Duration::ZERO && age.unsigned_abs() < SHOW_FOR;
    (fresh && (outcome.starts_with("held back") || outcome.starts_with("failed"))).then(|| last.to_string())
}

// ---- the release ---------------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
pub struct Release {
    pub tag: String,
    /// The tag without its leading `v`.
    pub version: String,
    /// (asset name, download URL)
    pub assets: Vec<(String, String)>,
}

impl Release {
    pub fn url_of(&self, name: &str) -> Option<&str> {
        self.assets.iter().find(|(n, _)| n == name).map(|(_, u)| u.as_str())
    }
}

/// Read a `releases/latest` answer. A draft, a prerelease, or a tag that is not `vX.Y.Z` is an
/// error naming why, never a release.
pub fn parse_release(v: &serde_json::Value) -> Result<Release, String> {
    if v.get("draft").and_then(|d| d.as_bool()).unwrap_or(false) {
        return Err("the latest release is a draft".into());
    }
    if v.get("prerelease").and_then(|d| d.as_bool()).unwrap_or(false) {
        return Err("the latest release is a prerelease".into());
    }
    let tag = v.get("tag_name").and_then(|t| t.as_str()).ok_or("the release has no tag_name")?;
    let version = tag.strip_prefix('v').unwrap_or("");
    if version_triple(version).is_none() {
        return Err(format!("the release tag {tag:?} is not of the form vX.Y.Z"));
    }
    let assets = v
        .get("assets")
        .and_then(|a| a.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|x| {
                    Some((
                        x.get("name")?.as_str()?.to_string(),
                        x.get("browser_download_url")?.as_str()?.to_string(),
                    ))
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(Release { tag: tag.to_string(), version: version.to_string(), assets })
}

/// The hex digest from a `.sha256` file (`<hex>  <name>`, as `sha256sum` writes it).
pub fn parse_sha256(text: &str) -> Option<String> {
    let first = text.split_whitespace().next()?;
    (first.len() == 64 && first.chars().all(|c| c.is_ascii_hexdigit()))
        .then(|| first.to_ascii_lowercase())
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A URL this module will fetch: `https`, or `http` to a loopback address (the tests' fake API).
fn url_allowed(url: &str) -> bool {
    if url.starts_with("https://") {
        return true;
    }
    ["http://127.0.0.1:", "http://127.0.0.1/", "http://localhost:", "http://localhost/", "http://[::1]"]
        .iter()
        .any(|p| url.starts_with(p))
}

enum Fetch {
    /// The server answered with this status: 403 and 429 are GitHub's rate limit.
    Status(u16),
    Other(String),
}

fn fetch(agent: &ureq::Agent, url: &str, limit: u64) -> Result<Vec<u8>, Fetch> {
    if !url_allowed(url) {
        return Err(Fetch::Other(format!("refusing to fetch {url}: not https")));
    }
    let resp = agent
        .get(url)
        .set("Accept", "application/vnd.github+json, application/octet-stream")
        .set("X-GitHub-Api-Version", "2022-11-28")
        .call()
        .map_err(|e| match e {
            ureq::Error::Status(code, _) => Fetch::Status(code),
            other => Fetch::Other(other.to_string()),
        })?;
    let mut body = Vec::new();
    resp.into_reader()
        .take(limit + 1)
        .read_to_end(&mut body)
        .map_err(|e| Fetch::Other(format!("reading {url}: {e}")))?;
    if body.len() as u64 > limit {
        return Err(Fetch::Other(format!("{url} is larger than {limit} bytes")));
    }
    Ok(body)
}

/// What an attempt ended as. Everything but `Failed` is the machine being fine.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Nothing to do, and why.
    Nothing(String),
    Installed { version: String, to: PathBuf, backup: PathBuf },
    /// Something went wrong that a person might want to know. Still exit 0.
    Failed(String),
}

/// Asked before an install: the new version and the installed one; `Err(reason)` holds it back.
pub type Guard<'a> = &'a dyn Fn(&str, Option<&str>) -> Result<(), String>;

/// Install the latest release of `repo` over `to`, if it is newer.
///
/// `guard` is asked once the release is known to be newer, with its version, and may hold the
/// install back with a reason; it is how the caller keeps clients behind the broker.
pub fn run(
    api: &str,
    repo: &str,
    to: &Path,
    dry_run: bool,
    guard: Guard,
) -> Outcome {
    let Some(asset) = platform_asset() else {
        return Outcome::Nothing(format!(
            "no release binary is published for {} {}",
            std::env::consts::OS,
            std::env::consts::ARCH
        ));
    };
    let tls = match crate::tls::client_config(None) {
        Ok(t) => t,
        Err(e) => return Outcome::Failed(e),
    };
    let agent = ureq::AgentBuilder::new()
        .tls_config(tls)
        .timeout_connect(Duration::from_secs(10))
        .timeout(Duration::from_secs(120))
        .user_agent(&format!("agent-msg-bus/{}", crate::VERSION))
        .build();

    let body = match fetch(&agent, &format!("{api}/repos/{repo}/releases/latest"), 4 * 1024 * 1024) {
        Ok(b) => b,
        // GitHub's rate limit is 403 (or 429). Doing nothing is the whole answer: the stamp has
        // already been written, so the next try is hours away.
        Err(Fetch::Status(c @ (403 | 429))) => {
            return Outcome::Nothing(format!("GitHub answered {c} (rate limited); trying again later"))
        }
        Err(Fetch::Status(c)) => {
            return Outcome::Nothing(format!("GitHub answered {c} for the latest release of {repo}"))
        }
        Err(Fetch::Other(e)) => return Outcome::Nothing(format!("cannot reach GitHub: {e}")),
    };
    let release = match serde_json::from_slice::<serde_json::Value>(&body)
        .map_err(|e| e.to_string())
        .and_then(|v| parse_release(&v))
    {
        Ok(r) => r,
        Err(e) => return Outcome::Nothing(e),
    };

    let installed = if to.exists() { version_of(to) } else { None };
    match crate::update::decide(Some(&release.version), installed.as_deref()) {
        crate::update::SelfUpdate::Install { .. } => {}
        crate::update::SelfUpdate::AlreadyCurrent(v) => {
            return Outcome::Nothing(format!("already on {v}; nothing to do"))
        }
        crate::update::SelfUpdate::SourceIsOlder { source, installed } => {
            return Outcome::Nothing(format!(
                "the latest release is {source} and {installed} is installed; keeping the newer one"
            ))
        }
        crate::update::SelfUpdate::CannotCompare { source, installed } => {
            return Outcome::Nothing(format!(
                "cannot tell whether {source} is newer than the installed {installed}; nothing changed"
            ))
        }
        crate::update::SelfUpdate::NoSource => return Outcome::Nothing("no release".into()),
    }
    if let Err(why) = guard(&release.version, installed.as_deref()) {
        return Outcome::Nothing(why);
    }
    if dry_run {
        return Outcome::Nothing(format!(
            "--dry-run: would install {} from {repo} over {}",
            release.tag,
            to.display()
        ));
    }

    let (Some(bin_url), Some(sha_url)) =
        (release.url_of(asset), release.url_of(&format!("{asset}.sha256")))
    else {
        return Outcome::Failed(format!("release {} has no {asset} and {asset}.sha256", release.tag));
    };
    let dir = to.parent().map(Path::to_path_buf).unwrap_or_default();
    let work = dir.join(format!("auto-update-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&work);
    if let Err(e) = std::fs::create_dir_all(&work) {
        return Outcome::Failed(format!("cannot create {}: {e}", work.display()));
    }
    let result = download_and_install(&agent, api, repo, &release, bin_url, sha_url, &work.join(asset), to);
    let _ = std::fs::remove_dir_all(&work);
    result
}

/// What a refused or skipped proof is as an outcome.
fn stopped(s: Stop) -> Outcome {
    match s {
        Stop::Skip(why) => Outcome::Nothing(why),
        Stop::Refuse(why) => Outcome::Failed(why),
    }
}

/// The commit the release's tag points at, once the tag is proven to be the owner's: the tag's ref
/// and then its tag object from the git database, whose signed payload `ssh-keygen` checks.
fn proven_tag_commit(
    agent: &ureq::Agent,
    api: &str,
    repo: &str,
    tag: &str,
    work: &Path,
) -> Result<String, Stop> {
    let signers = crate::provenance::signers()?;
    let get = |url: String| -> Result<serde_json::Value, Stop> {
        let body = fetch(agent, &url, 1024 * 1024).map_err(|e| {
            Stop::Refuse(format!(
                "cannot read the release tag {tag} from GitHub: {}",
                match e {
                    Fetch::Status(c) => format!("status {c}"),
                    Fetch::Other(s) => s,
                }
            ))
        })?;
        serde_json::from_slice(&body)
            .map_err(|e| Stop::Refuse(format!("GitHub's answer for the release tag {tag} is not JSON: {e}")))
    };
    let r = get(format!("{api}/repos/{repo}/git/ref/tags/{tag}"))?;
    // An exact ref is an object; a prefix match is a list, from which only the exact name counts.
    let r = match &r {
        serde_json::Value::Array(a) => {
            a.iter().find(|x| x.get("ref").and_then(|n| n.as_str()) == Some(&format!("refs/tags/{tag}")))
        }
        one => Some(one),
    }
    .ok_or_else(|| Stop::Refuse(format!("GitHub has no ref for the release tag {tag}; nothing installed")))?;
    let (kind, sha) = (
        r.pointer("/object/type").and_then(|x| x.as_str()).unwrap_or(""),
        r.pointer("/object/sha").and_then(|x| x.as_str()).unwrap_or(""),
    );
    if kind != "tag" || sha.len() != 40 || !sha.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(Stop::Refuse(format!(
            "the release tag {tag} is not an annotated tag, so it carries no signature; nothing installed"
        )));
    }
    let obj = get(format!("{api}/repos/{repo}/git/tags/{sha}"))?;
    crate::provenance::verify_tag_signature(tag, &obj, &signers, work)
}

#[allow(clippy::too_many_arguments)]
fn download_and_install(
    agent: &ureq::Agent,
    api: &str,
    repo: &str,
    release: &Release,
    bin_url: &str,
    sha_url: &str,
    file: &Path,
    to: &Path,
) -> Outcome {
    let describe = |e: Fetch| match e {
        Fetch::Status(c) => format!("status {c}"),
        Fetch::Other(s) => s,
    };
    let sha_text = match fetch(agent, sha_url, 4096) {
        Ok(b) => String::from_utf8_lossy(&b).to_string(),
        Err(e) => return Outcome::Failed(format!("cannot fetch the checksum: {}", describe(e))),
    };
    let Some(expected) = parse_sha256(&sha_text) else {
        return Outcome::Failed("the .sha256 asset does not start with a SHA-256 hash".into());
    };
    // The owner's signature on the tag, before the large download. Both tools must be there first.
    let work = file.parent().unwrap_or(Path::new("."));
    if let Err(s) = crate::provenance::tools_available() {
        return stopped(s);
    }
    let commit = match proven_tag_commit(agent, api, repo, &release.tag, work) {
        Ok(c) => c,
        Err(s) => return stopped(s),
    };
    let bytes = match fetch(agent, bin_url, MAX_DOWNLOAD) {
        Ok(b) => b,
        Err(e) => return Outcome::Failed(format!("cannot fetch the binary: {}", describe(e))),
    };
    let got = sha256_hex(&bytes);
    if got != expected {
        return Outcome::Failed(format!(
            "SHA-256 mismatch for the {} download (expected {expected}, got {got}); nothing installed",
            release.tag
        ));
    }
    if let Err(e) = std::fs::write(file, &bytes) {
        return Outcome::Failed(format!("cannot write {}: {e}", file.display()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o755));
    }
    // The build must be attested as made by this repository's release workflow from that commit.
    if let Err(s) = crate::provenance::verify_attestation(file, repo, &release.tag, &commit) {
        return stopped(s);
    }
    // Ask the download what it is before it goes anywhere: it must be exactly the tag.
    let p = match plan(file, to) {
        Ok(p) => p,
        Err(e) => return Outcome::Failed(e),
    };
    if p.from_version != release.version {
        return Outcome::Failed(format!(
            "the downloaded binary reports {} but the release is {}; nothing installed",
            p.from_version, release.tag
        ));
    }
    if let Err(e) = apply(&p) {
        return Outcome::Failed(e);
    }
    let _ = tidy(to, KEEP_OLD, false);
    Outcome::Installed { version: release.version.clone(), to: p.to, backup: p.backup }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("amb-autoupdate-unit-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn sha256_matches_the_known_vector() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn a_sha256_file_is_read_the_way_sha256sum_writes_it() {
        let h = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        assert_eq!(parse_sha256(&format!("{h}  agent-msg-bus-linux-x86_64\n")).as_deref(), Some(h));
        assert_eq!(parse_sha256(&format!("{}  x", h.to_uppercase())).as_deref(), Some(h));
        assert_eq!(parse_sha256("not a hash  x"), None);
        assert_eq!(parse_sha256(""), None);
    }

    #[test]
    fn only_a_stable_vx_y_z_release_is_one() {
        let ok = serde_json::json!({"tag_name": "v1.2.3", "assets": []});
        assert_eq!(parse_release(&ok).unwrap().version, "1.2.3");
        for bad in [
            serde_json::json!({"tag_name": "v1.2.3", "draft": true}),
            serde_json::json!({"tag_name": "v1.2.3", "prerelease": true}),
            serde_json::json!({"tag_name": "v1.2.3-rc1"}),
            serde_json::json!({"tag_name": "1.2.3"}),
            serde_json::json!({"tag_name": "nightly"}),
            serde_json::json!({}),
        ] {
            assert!(parse_release(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn plain_http_is_only_for_loopback() {
        assert!(url_allowed("https://api.github.com/x"));
        assert!(url_allowed("http://127.0.0.1:8080/x"));
        assert!(!url_allowed("http://api.github.com/x"));
        assert!(!url_allowed("http://127.0.0.1.evil.example/x"));
        assert!(!url_allowed("ftp://x"));
    }

    #[test]
    fn the_stamp_gates_for_six_hours() {
        let d = tmp("stamp");
        assert!(due_at(&d, 1_000_000), "no stamp is due");
        std::fs::write(d.join(STAMP_FILE), "1000000").unwrap();
        assert!(!due_at(&d, 1_000_000 + 3600));
        assert!(due_at(&d, 1_000_000 + 6 * 3600));
        assert!(due_at(&d, 999_000), "a stamp from the future is not trusted");
        std::fs::write(d.join(STAMP_FILE), "junk").unwrap();
        assert!(due_at(&d, 1_000_000));
    }

    #[test]
    fn only_one_of_two_lockers_gets_the_lock() {
        let d = tmp("lock");
        let a = try_lock(&d).expect("first locker");
        assert!(try_lock(&d).is_none(), "second locker got it too");
        drop(a);
        assert!(try_lock(&d).is_some(), "the lock was not released on drop");
    }
}
