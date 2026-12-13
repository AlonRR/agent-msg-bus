//! The relay restarting itself onto a newer installed build.
//!
//! `update` swaps the installed binary by renaming the old one aside, which is why it never kills
//! anything, and the price is that a long-lived relay keeps running the old build until something
//! restarts it. With updates now automatic, "until a human restarts it" is "for ever", so the relay
//! does it itself, at a moment when nobody is being sent anything.
//!
//! **The handover.** The relay decides, drops its listener (so the port is free), then:
//!
//! - on Unix it `exec`s the installed binary with its own original arguments: same process, same
//!   supervisor, nothing to hand over but a port the exec closes;
//! - on Windows, where there is no exec, it starts the installed binary as a hidden child with the
//!   same arguments and `AMB_RELAY_SUCCESSOR=1`, which makes that child retry the bind for up to
//!   a minute, waits for the child's `/health` to report the new version, and exits. If the child
//!   does not come up in time the old relay kills it, binds again and carries on, and does not try
//!   the same version a second time.
//!
//! Sessions' `watch` processes already reconnect when the relay's socket closes (backoff from one
//! second), and the broker holds mail while nobody is subscribed, so a handover costs a session a
//! second or two of reconnect, not a message.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// How often the installed build is compared with this one.
const CHECK_EVERY: Duration = Duration::from_secs(600);
/// How long nothing must have been forwarded before the restart goes ahead.
const QUIET_FOR: Duration = Duration::from_secs(30);
/// The longest the relay waits for that quiet before restarting anyway: a relay that is never quiet
/// would otherwise stay on the old build for ever.
const MAX_WAIT: Duration = Duration::from_secs(600);
/// How long the old relay waits for a successor to answer before taking its port back.
const SUCCESSOR_DEADLINE: Duration = Duration::from_secs(20);
/// How long a successor keeps trying to bind a port the old relay may not have let go of yet.
pub const SUCCESSOR_BIND_FOR: Duration = Duration::from_secs(60);

static START: OnceLock<Instant> = OnceLock::new();
static LAST_FRAME_MS: AtomicU64 = AtomicU64::new(0);

fn since_start() -> Duration {
    START.get_or_init(Instant::now).elapsed()
}

/// Call once at relay start, so "quiet since" has a beginning.
pub fn init() {
    let _ = START.get_or_init(Instant::now);
}

/// A frame was just forwarded to a session.
pub fn note_frame() {
    LAST_FRAME_MS.store(since_start().as_millis() as u64, Ordering::Relaxed);
}

/// How long since a frame was last forwarded (or since the relay started).
pub fn quiet_for() -> Duration {
    since_start().saturating_sub(Duration::from_millis(LAST_FRAME_MS.load(Ordering::Relaxed)))
}

/// The build this relay is. `AMB_RELAY_VERSION_OVERRIDE` replaces it **for tests only**, so a test
/// can run a relay that is older than the binary installed next to it.
pub fn own_version() -> String {
    std::env::var("AMB_RELAY_VERSION_OVERRIDE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| crate::VERSION.to_string())
}

fn falsey(s: &str) -> bool {
    matches!(s.trim().to_ascii_lowercase().as_str(), "0" | "false" | "off" | "no")
}

/// Whether the relay may restart itself: on unless `AMB_RELAY_SELF_RESTART=0` or
/// `"relay_self_restart": false` in the config file.
pub fn enabled() -> bool {
    if std::env::var("AMB_RELAY_SELF_RESTART").map(|v| falsey(&v)).unwrap_or(false) {
        return false;
    }
    let off = std::fs::read_to_string(crate::hook::config_path())
        .ok()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
        .and_then(|c| c.get("relay_self_restart").and_then(|v| v.as_bool()))
        == Some(false);
    !off
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub check_every: Duration,
    pub quiet_for: Duration,
    pub max_wait: Duration,
    pub installed: PathBuf,
}

fn env_ms(name: &str, default: Duration) -> Duration {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(default)
}

impl Settings {
    /// The settings, or `None` when the relay is not to restart itself. The `_MS` variables shorten
    /// the intervals **for tests only**.
    pub fn from_env() -> Option<Settings> {
        enabled().then(|| Settings {
            check_every: env_ms("AMB_RELAY_RESTART_CHECK_MS", CHECK_EVERY),
            quiet_for: env_ms("AMB_RELAY_RESTART_QUIET_MS", QUIET_FOR),
            max_wait: env_ms("AMB_RELAY_RESTART_MAX_WAIT_MS", MAX_WAIT),
            installed: crate::autoupdate::installed_path(),
        })
    }
}

/// The installed build's version if it is strictly newer than `own` and is not `skip` (a version
/// whose handover already failed). Runs the binary, so call it off the async threads.
pub fn newer_installed(own: &str, installed: &Path, skip: Option<&str>) -> Option<String> {
    let theirs = crate::update::version_of(installed)?;
    if skip == Some(theirs.as_str()) {
        return None;
    }
    (crate::update::version_triple(&theirs)? > crate::update::version_triple(own)?).then_some(theirs)
}

/// Resolves, with the version to restart onto, when the installed build is newer and the moment is
/// quiet (or `max_wait` has passed since it was noticed).
pub async fn wait_for_restart(s: &Settings, own: &str, skip: Option<&str>) -> String {
    loop {
        tokio::time::sleep(s.check_every).await;
        let (installed, own_c, skip_c) = (s.installed.clone(), own.to_string(), skip.map(str::to_string));
        let found = tokio::task::spawn_blocking(move || newer_installed(&own_c, &installed, skip_c.as_deref()))
            .await
            .ok()
            .flatten();
        let Some(target) = found else { continue };
        eprintln!(
            "relay: the installed build is {target}, newer than this relay's {own}; waiting for a quiet \
             moment ({}s without a forwarded frame, at most {}s)",
            s.quiet_for.as_secs_f32(),
            s.max_wait.as_secs()
        );
        let noticed = Instant::now();
        loop {
            if quiet_for() >= s.quiet_for || noticed.elapsed() >= s.max_wait {
                return target;
            }
            tokio::time::sleep(Duration::from_millis(100).min(s.quiet_for)).await;
        }
    }
}

/// The relay's own arguments, to be passed again to the successor.
pub fn own_args() -> Vec<OsString> {
    std::env::args_os().skip(1).collect()
}

/// Start the successor: the installed binary with this relay's arguments.
///
/// Unix: replaces this process (returns only on failure). Windows: starts it hidden, with this
/// relay's stdout and stderr (so its log goes where the old one's did), in its own process group
/// and, if the job allows, outside this process's job, and returns the child.
pub fn launch_successor(installed: &Path) -> std::io::Result<Option<std::process::Child>> {
    let mut cmd = std::process::Command::new(installed);
    cmd.args(own_args()).env("AMB_RELAY_SUCCESSOR", "1").env_remove("AMB_RELAY_VERSION_OVERRIDE");
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let e = cmd.exec();
        Err(e)
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x0100_0000;
        cmd.stdin(std::process::Stdio::null());
        let base = CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW;
        cmd.creation_flags(base | CREATE_BREAKAWAY_FROM_JOB);
        match cmd.spawn() {
            Ok(c) => Ok(Some(c)),
            Err(_) => {
                cmd.creation_flags(base);
                cmd.spawn().map(Some)
            }
        }
    }
}

/// Wait for a successor on `listen` to report `target`, up to `SUCCESSOR_DEADLINE`.
pub fn successor_is_up(listen: &str, target: &str) -> bool {
    let end = Instant::now() + SUCCESSOR_DEADLINE;
    while Instant::now() < end {
        let up = crate::hook::relay_health(listen, Duration::from_millis(500))
            .and_then(|v| v.get("version").and_then(|x| x.as_str()).map(str::to_string));
        if up.as_deref() == Some(target) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn falsey_words_switch_it_off() {
        for w in ["0", "false", "OFF", " no "] {
            assert!(falsey(w), "{w}");
        }
        assert!(!falsey("1") && !falsey("") && !falsey("yes"));
    }

    #[test]
    fn a_frame_resets_the_quiet_clock() {
        init();
        std::thread::sleep(Duration::from_millis(60)); // Skip-reason: the clock under test is wall time
        assert!(quiet_for() >= Duration::from_millis(50));
        note_frame();
        assert!(quiet_for() < Duration::from_millis(50));
    }
}
