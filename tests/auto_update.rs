//! `self-update` from a GitHub release, and the session-start hook that triggers it.
//!
//! Everything runs against a fake GitHub API on loopback and a temp install folder. Nothing here
//! can touch the real install: every run names `--to` or `AMB_INSTALLED_BINARY`, and points
//! `LOCALAPPDATA`, `HOME` and `USERPROFILE` at a temp folder, so the default install path and the
//! real config are out of reach even if a test forgot an argument.
//!
//! The "installed" binary the fakes replace is a tiny script that prints an older version (a
//! `.cmd` file on Windows, a shell script elsewhere): `version_of` runs it like any binary. The
//! "release asset" is a copy of the real test binary, which really reports the crate's version, so
//! the tag the fake release carries is `v` + that version and `--version` of the download matches.

mod common;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_agent-msg-bus");
const VERSION: &str = env!("CARGO_PKG_VERSION");
const REPO: &str = "AlonRR/agent-msg-bus";

fn asset_name() -> &'static str {
    if cfg!(windows) {
        "agent-msg-bus-windows-x86_64.exe"
    } else {
        "agent-msg-bus-linux-x86_64"
    }
}

fn scratch(name: &str) -> PathBuf {
    let d = common::scratch(&format!("amb-autoupdate-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d); // never inherit an earlier run's files
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// A stand-in for an installed binary that reports `version`.
#[cfg(windows)]
fn fake_installed(dir: &Path, version: &str) -> PathBuf {
    let p = dir.join("agent-msg-bus.cmd");
    std::fs::write(&p, format!("@echo agent-msg-bus {version}\r\n")).unwrap();
    p
}

#[cfg(unix)]
fn fake_installed(dir: &Path, version: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.join("agent-msg-bus");
    std::fs::write(&p, format!("#!/bin/sh\necho agent-msg-bus {version}\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    p
}

fn sha256_hex(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

// ---- the owner's key, and a gh that answers `attestation verify` -----------------------------------
//
// The key the client trusts is thrown away with the test run: ssh-keygen makes it in a temp folder
// when the first test needs it, and the config's `update_signers` points the client at it. The
// compiled-in key is checked against the real v0.5.1 tag in src/provenance.rs's own tests.

const COMMIT: &str = "1111111111111111111111111111111111111111";
const OTHER_COMMIT: &str = "2222222222222222222222222222222222222222";
const TAG_OBJECT: &str = "3333333333333333333333333333333333333333";
const SIGNER_PRINCIPAL: &str = "agent-msg-bus-release";

struct Keys {
    /// An allowed_signers file holding the trusted public key only.
    signers: PathBuf,
    trusted: PathBuf,
    other: PathBuf,
}

fn unique() -> usize {
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
}

/// The throwaway keys, made once per test thread: their directory goes when the thread does, so a
/// process-wide copy would be pulled from under every test still running.
fn keys() -> &'static Keys {
    thread_local! {
        static K: &'static Keys = Box::leak(Box::new(make_keys()));
    }
    K.with(|k| *k)
}

fn make_keys() -> Keys {
    {
        let dir = common::scratch(&format!("amb-autoupdate-keys-{}-{}", std::process::id(), unique()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let make = |name: &str| {
            let f = dir.join(name);
            let st = Command::new("ssh-keygen")
                .args(["-q", "-t", "ed25519", "-N", "", "-C", "throwaway-test-key", "-f"])
                .arg(&f)
                .status()
                .expect("ssh-keygen is needed to run these tests");
            assert!(st.success());
            f
        };
        let trusted = make("trusted");
        let other = make("other");
        let public = std::fs::read_to_string(dir.join("trusted.pub")).unwrap();
        let signers = dir.join("allowed_signers");
        std::fs::write(&signers, format!("{SIGNER_PRINCIPAL} namespaces=\"git\" {}", public.trim())).unwrap();
        Keys { signers, trusted, other }
    }
}

/// What `git tag -s` would have signed: the tag object without its signature.
fn tag_payload(tag: &str, commit: &str) -> String {
    format!("object {commit}\ntype commit\ntag {tag}\ntagger T <t@example.invalid> 1797183800 +0200\n\n{tag}\n")
}

fn sign(key: &Path, payload: &str) -> String {
    let name = format!("amb-autoupdate-payload-{}-{}", std::process::id(), unique());
    let f = common::scratch(&name);
    common::scratch(&format!("{name}.sig")); // ssh-keygen writes the signature beside the payload
    std::fs::write(&f, payload).unwrap();
    let st = Command::new("ssh-keygen").args(["-Y", "sign", "-n", "git", "-f"]).arg(key).arg(&f).output().unwrap();
    assert!(st.status.success(), "{}", String::from_utf8_lossy(&st.stderr));
    let mut sig = f.clone().into_os_string();
    sig.push(".sig");
    std::fs::read_to_string(sig).unwrap()
}

/// How the release's tag is signed.
#[derive(Clone, Copy, PartialEq)]
enum Signing {
    /// By the pinned key.
    Trusted,
    OtherKey,
    Unsigned,
    /// A lightweight tag: the ref points straight at the commit.
    Lightweight,
    /// Validly signed, then one byte of the payload changed, while the API still says `verified`.
    Tampered,
    /// A genuine signature by the pinned key on a different tag's object (a replay).
    WrongTag,
}

/// What the stand-in `gh` does when asked to verify an attestation.
#[derive(Clone, Copy, PartialEq)]
enum Gh {
    /// Attests the tag's commit, from the right workflow, on the tag's ref.
    Good,
    AttestsOtherCommit,
    /// Verification fails: no attestation for the file.
    Fails,
    /// gh is installed and not logged in (its exit code 4).
    NotLoggedIn,
    /// No gh at all.
    Missing,
}

fn make_gh(spec: &Spec) -> (PathBuf, PathBuf) {
    let dir = common::scratch(&format!("amb-autoupdate-gh-{}-{}", std::process::id(), unique()));
    std::fs::create_dir_all(&dir).unwrap();
    let attested = if spec.gh == Gh::AttestsOtherCommit { OTHER_COMMIT } else { COMMIT };
    let out = serde_json::json!([{ "verificationResult": { "signature": { "certificate": {
        "sourceRepositoryDigest": attested,
        "sourceRepositoryRef": format!("refs/tags/{}", spec.tag),
        "sourceRepositoryURI": format!("https://github.com/{REPO}"),
        "buildSignerURI": format!("https://github.com/{REPO}/.github/workflows/release.yml@refs/tags/{}", spec.tag),
    }}}}]);
    let (json, rc, err) = match spec.gh {
        Gh::Fails => (String::new(), 1, "Error: no attestations found\n"),
        Gh::NotLoggedIn => (
            String::new(),
            4,
            "To get started with GitHub CLI, please run:  gh auth login\n",
        ),
        _ => (out.to_string(), 0, ""),
    };
    std::fs::write(dir.join("out.json"), json).unwrap();
    std::fs::write(dir.join("rc.txt"), rc.to_string()).unwrap();
    if !err.is_empty() {
        std::fs::write(dir.join("err.txt"), err).unwrap();
    }
    #[cfg(windows)]
    let script = {
        let p = dir.join("gh.cmd");
        std::fs::write(
            &p,
            "@echo off\r\nif \"%~1\"==\"--version\" (\r\n  echo gh version 0.0.0-fake\r\n  exit /b 0\r\n)\r\n\
             echo %* > \"%~dp0args.txt\"\r\nif exist \"%~dp0err.txt\" type \"%~dp0err.txt\" 1>&2\r\n\
             type \"%~dp0out.json\"\r\nset /p RC=<\"%~dp0rc.txt\"\r\nexit /b %RC%\r\n",
        )
        .unwrap();
        p
    };
    #[cfg(unix)]
    let script = {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join("gh");
        std::fs::write(
            &p,
            "#!/bin/sh\nd=$(dirname \"$0\")\n[ \"$1\" = \"--version\" ] && { echo gh version 0.0.0-fake; exit 0; }\n\
             echo \"$@\" > \"$d/args.txt\"\n[ -f \"$d/err.txt\" ] && cat \"$d/err.txt\" >&2\ncat \"$d/out.json\"\n\
             exit $(cat \"$d/rc.txt\")\n",
        )
        .unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    };
    (script, dir)
}

/// The binary under test and its hash, read once for the whole run.
fn built() -> (&'static [u8], &'static str) {
    static B: std::sync::OnceLock<(Vec<u8>, String)> = std::sync::OnceLock::new();
    let (bytes, sha) = B.get_or_init(|| {
        let bytes = std::fs::read(BIN).unwrap();
        let sha = sha256_hex(&bytes);
        (bytes, sha)
    });
    (bytes, sha)
}

#[derive(Clone)]
struct Spec {
    tag: String,
    prerelease: bool,
    draft: bool,
    /// What the release API answers; anything but 200 carries no body worth reading.
    api_status: u16,
    /// Shared, never copied: a fake server's thread lives until the test process ends, and the debug
    /// binary is over 100 MB, so a copy per server reached 4 GB on Linux.
    asset: &'static [u8],
    /// The `.sha256` file's content.
    sha_file: String,
    api_delay: Duration,
    signing: Signing,
    gh: Gh,
    /// The client is pointed at an ssh-keygen that does not exist.
    no_ssh_keygen: bool,
}

impl Spec {
    fn good() -> Spec {
        let (asset, sha) = built();
        let sha_file = format!("{sha}  {}\n", asset_name());
        Spec {
            tag: format!("v{VERSION}"),
            prerelease: false,
            draft: false,
            api_status: 200,
            asset,
            sha_file,
            api_delay: Duration::ZERO,
            signing: Signing::Trusted,
            gh: Gh::Good,
            no_ssh_keygen: false,
        }
    }
}

struct Fake {
    base: String,
    hits: Arc<Mutex<Vec<String>>>,
    /// Environment the client is started with to reach this fake's gh and ssh-keygen.
    env: Vec<(&'static str, std::ffi::OsString)>,
    gh_dir: PathBuf,
}

impl Fake {
    fn count(&self, needle: &str) -> usize {
        self.hits.lock().unwrap().iter().filter(|h| h.contains(needle)).count()
    }
    fn exact(&self, path: &str) -> usize {
        self.hits.lock().unwrap().iter().filter(|h| h.as_str() == path).count()
    }
    fn total(&self) -> usize {
        self.hits.lock().unwrap().len()
    }
    /// The arguments the stand-in gh was last run with to verify, if it was.
    fn gh_args(&self) -> Option<String> {
        std::fs::read_to_string(self.gh_dir.join("args.txt")).ok().map(|s| s.trim().to_string())
    }
}

fn serve(spec: Spec) -> Fake {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let base = format!("http://127.0.0.1:{port}");
    let hits = Arc::new(Mutex::new(Vec::new()));
    let (b2, h2) = (base.clone(), hits.clone());

    // The tag, as GitHub's git database serves it.
    let k = keys();
    let signed = |key: &Path, payload: &str| (payload.to_string(), sign(key, payload));
    let tag_ref = if spec.signing == Signing::Lightweight {
        serde_json::json!({"ref": format!("refs/tags/{}", spec.tag), "object": {"sha": COMMIT, "type": "commit"}})
    } else {
        serde_json::json!({"ref": format!("refs/tags/{}", spec.tag), "object": {"sha": TAG_OBJECT, "type": "tag"}})
    };
    let own = tag_payload(&spec.tag, COMMIT);
    let verification = match spec.signing {
        Signing::Trusted => {
            let (p, s) = signed(&k.trusted, &own);
            serde_json::json!({"verified": true, "reason": "valid", "payload": p, "signature": s})
        }
        Signing::OtherKey => {
            let (p, s) = signed(&k.other, &own);
            serde_json::json!({"verified": true, "reason": "valid", "payload": p, "signature": s})
        }
        Signing::Tampered => {
            let (_, s) = signed(&k.trusted, &own);
            let p = own.replace("tagger T", "tagger X");
            serde_json::json!({"verified": true, "reason": "valid", "payload": p, "signature": s})
        }
        Signing::WrongTag => {
            let (p, s) = signed(&k.trusted, &tag_payload("v0.0.9", COMMIT));
            serde_json::json!({"verified": true, "reason": "valid", "payload": p, "signature": s})
        }
        Signing::Unsigned | Signing::Lightweight => {
            serde_json::json!({"verified": false, "reason": "unsigned", "payload": null, "signature": null})
        }
    };
    let tag_object = serde_json::json!({
        "sha": TAG_OBJECT, "tag": spec.tag,
        "object": {"sha": COMMIT, "type": "commit"},
        "verification": verification,
    });
    let (gh, gh_dir) = make_gh(&spec);
    let mut env: Vec<(&'static str, std::ffi::OsString)> = Vec::new();
    env.push(("AMB_GH", if spec.gh == Gh::Missing { gh_dir.join("no-such-gh").into() } else { gh.into() }));
    if spec.no_ssh_keygen {
        env.push(("AMB_SSH_KEYGEN", gh_dir.join("no-such-ssh-keygen").into()));
    }

    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut s) = conn else { continue };
            let (spec, base, hits) = (spec.clone(), b2.clone(), h2.clone());
            let (tag_ref, tag_object) = (tag_ref.clone(), tag_object.clone());
            std::thread::spawn(move || {
                let mut buf = [0u8; 4096];
                let n = s.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let path = req.split_whitespace().nth(1).unwrap_or("/").to_string();
                hits.lock().unwrap().push(path.clone());
                let (status, ctype, body): (u16, &str, std::borrow::Cow<'static, [u8]>) =
                    if path == format!("/repos/{REPO}/git/ref/tags/{}", spec.tag) {
                        (200, "application/json", tag_ref.to_string().into_bytes().into())
                    } else if path == format!("/repos/{REPO}/git/tags/{TAG_OBJECT}") {
                        (200, "application/json", tag_object.to_string().into_bytes().into())
                    } else if path == format!("/repos/{REPO}/releases/latest") {
                        std::thread::sleep(spec.api_delay);
                        if spec.api_status != 200 {
                            (spec.api_status, "application/json", b"{\"message\":\"nope\"}"[..].into())
                        } else {
                            let json = serde_json::json!({
                                "tag_name": spec.tag,
                                "draft": spec.draft,
                                "prerelease": spec.prerelease,
                                "assets": [
                                    {"name": asset_name(),
                                     "browser_download_url": format!("{base}/dl/{}", asset_name())},
                                    {"name": format!("{}.sha256", asset_name()),
                                     "browser_download_url": format!("{base}/dl/{}.sha256", asset_name())},
                                ],
                            });
                            (200, "application/json", json.to_string().into_bytes().into())
                        }
                    } else if path == format!("/dl/{}", asset_name()) {
                        (200, "application/octet-stream", spec.asset.into())
                    } else if path == format!("/dl/{}.sha256", asset_name()) {
                        (200, "text/plain", spec.sha_file.clone().into_bytes().into())
                    } else {
                        (404, "text/plain", b"not found"[..].into())
                    };
                let head = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = s.write_all(head.as_bytes());
                let _ = s.write_all(&body);
            });
        }
    });
    Fake { base, hits, env, gh_dir }
}

/// A broker that answers `/health` with `version` (or with no version at all), on loopback.
fn broker(version: Option<&'static str>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut s) = conn else { continue };
            std::thread::spawn(move || {
                let mut buf = [0u8; 2048];
                let _ = s.read(&mut buf);
                let body = match version {
                    Some(v) => format!(r#"{{"ok":true,"role":"broker","version":"{v}"}}"#),
                    None => r#"{"ok":true,"role":"broker"}"#.to_string(),
                };
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = s.write_all(head.as_bytes());
                let _ = s.write_all(body.as_bytes());
            });
        }
    });
    url
}

/// The config file a machine on the bus has, naming `broker_url`. Replaces any earlier one.
fn write_config(home: &Path, broker_url: &str) {
    std::fs::create_dir_all(home.join(".agent-msg-bus")).unwrap();
    std::fs::write(
        home.join(".agent-msg-bus").join("config.json"),
        serde_json::json!({"url": broker_url, "machine": "m", "token": "t", "relay": "127.0.0.1:1",
                           "update_signers": keys().signers})
        .to_string(),
    )
    .unwrap();
}

/// A broker far ahead of any build under test, so a test about something else is never held back.
fn modern_broker() -> &'static str {
    static URL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    URL.get_or_init(|| broker(Some("99.0.0")))
}

/// A command for the binary with every ambient setting that could reach the real machine removed.
fn cmd(home: &Path, fake: Option<&Fake>) -> Command {
    if !home.join(".agent-msg-bus").join("config.json").exists() {
        write_config(home, modern_broker());
    }
    let mut c = Command::new(BIN);
    c.env("HOME", home)
        .env("USERPROFILE", home)
        .env("LOCALAPPDATA", home.join("localappdata"))
        .env_remove("AMB_UPDATE_SOURCE")
        .env_remove("AMB_AUTO_UPDATE")
        .env_remove("AMB_INSTALLED_BINARY")
        .env_remove("AMB_GITHUB_API")
        .env_remove("AMB_GH")
        .env_remove("AMB_SSH_KEYGEN")
        .stdin(Stdio::null());
    if let Some(f) = fake {
        c.env("AMB_GITHUB_API", &f.base);
        for (k, v) in &f.env {
            c.env(k, v);
        }
    }
    c
}

fn self_update(home: &Path, fake: &Fake, to: &Path, extra: &[&str]) -> std::process::Output {
    let out = cmd(home, Some(fake))
        .args(["self-update", "--to"])
        .arg(to)
        .args(extra)
        .output()
        .unwrap();
    assert!(out.status.success(), "self-update must always exit 0: {out:?}");
    out
}

fn say(o: &std::process::Output) -> String {
    format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

fn backups(to: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(to.parent().unwrap().join("old"))
        .map(|rd| rd.filter_map(|e| e.ok()).map(|e| e.path()).collect())
        .unwrap_or_default()
}

#[test]
fn a_newer_release_is_downloaded_verified_and_swapped_in() {
    let d = scratch("install");
    let to = fake_installed(&d, "0.0.1");
    let spec = Spec::good();
    let fake = serve(spec.clone());

    let out = self_update(&d, &fake, &to, &[]);

    assert_eq!(std::fs::read(&to).unwrap(), spec.asset, "the release binary is not in place: {}", say(&out));
    assert_eq!(backups(&to).len(), 1, "the replaced build was not kept aside: {}", say(&out));
    assert_eq!(fake.count("releases/latest"), 1);
    assert_eq!(fake.count(&format!("/dl/{}", asset_name())), 2, "binary and .sha256 both fetched");
}

#[test]
fn a_hash_that_does_not_match_installs_nothing() {
    let d = scratch("badhash");
    let to = fake_installed(&d, "0.0.1");
    let before = std::fs::read(&to).unwrap();
    let mut spec = Spec::good();
    spec.sha_file = format!("{}  {}\n", "0".repeat(64), asset_name());
    let fake = serve(spec);

    let out = self_update(&d, &fake, &to, &[]);

    assert_eq!(std::fs::read(&to).unwrap(), before, "installed a download whose hash did not match");
    assert!(say(&out).to_lowercase().contains("sha-256") || say(&out).to_lowercase().contains("hash"));
    assert!(backups(&to).is_empty());
}

#[test]
fn a_binary_that_does_not_report_the_tag_is_refused() {
    let d = scratch("wrongversion");
    let to = fake_installed(&d, "0.0.1");
    let before = std::fs::read(&to).unwrap();
    let mut spec = Spec::good();
    spec.tag = "v99.0.0".into(); // the asset really reports VERSION
    let fake = serve(spec);

    let out = self_update(&d, &fake, &to, &[]);

    assert_eq!(std::fs::read(&to).unwrap(), before, "installed a binary that disagrees with its tag");
    assert!(say(&out).contains("99.0.0"), "the refusal does not name the tag: {}", say(&out));
}

#[test]
fn an_older_release_never_replaces_a_newer_install() {
    let d = scratch("nodowngrade");
    let to = fake_installed(&d, "99.0.0");
    let before = std::fs::read(&to).unwrap();
    let fake = serve(Spec::good());

    self_update(&d, &fake, &to, &[]);

    assert_eq!(std::fs::read(&to).unwrap(), before);
    assert_eq!(fake.count("/dl/"), 0, "downloaded a binary it was never going to install");
}

#[test]
fn a_prerelease_or_a_draft_is_never_installed() {
    for (name, pre, draft) in [("pre", true, false), ("draft", false, true)] {
        let d = scratch(name);
        let to = fake_installed(&d, "0.0.1");
        let before = std::fs::read(&to).unwrap();
        let mut spec = Spec::good();
        spec.prerelease = pre;
        spec.draft = draft;
        let fake = serve(spec);

        self_update(&d, &fake, &to, &[]);

        assert_eq!(std::fs::read(&to).unwrap(), before, "{name}: installed it");
        assert_eq!(fake.count("/dl/"), 0, "{name}: downloaded it");
    }
}

#[test]
fn a_rate_limit_or_an_error_does_nothing_and_exits_zero() {
    for status in [403u16, 429, 500, 404] {
        let d = scratch(&format!("status{status}"));
        let to = fake_installed(&d, "0.0.1");
        let before = std::fs::read(&to).unwrap();
        let mut spec = Spec::good();
        spec.api_status = status;
        let fake = serve(spec);

        self_update(&d, &fake, &to, &[]);

        assert_eq!(std::fs::read(&to).unwrap(), before, "{status}: touched the install");
        assert_eq!(fake.count("/dl/"), 0, "{status}: went on to download");
    }
}

#[test]
fn the_opt_out_stops_the_github_source_by_env_and_by_config() {
    // By environment.
    let d = scratch("optout-env");
    let to = fake_installed(&d, "0.0.1");
    let fake = serve(Spec::good());
    let out = cmd(&d, Some(&fake))
        .env("AMB_AUTO_UPDATE", "0")
        .args(["self-update", "--to"])
        .arg(&to)
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(fake.total(), 0, "asked GitHub with AMB_AUTO_UPDATE=0");

    // By the config file's `auto_update` key, in a config too incomplete to load as a whole.
    let d = scratch("optout-config");
    let to = fake_installed(&d, "0.0.1");
    std::fs::create_dir_all(d.join(".agent-msg-bus")).unwrap();
    std::fs::write(d.join(".agent-msg-bus").join("config.json"), r#"{"auto_update": false}"#).unwrap();
    let fake = serve(Spec::good());
    self_update(&d, &fake, &to, &[]);
    assert_eq!(fake.total(), 0, "asked GitHub with auto_update: false");
}

#[test]
fn an_explicit_source_beats_github() {
    let d = scratch("precedence");
    let to = fake_installed(&d, "0.0.1");
    let src = d.join("built.bin");
    std::fs::copy(BIN, &src).unwrap();
    let fake = serve(Spec::good());

    let out = cmd(&d, Some(&fake))
        .env("AMB_UPDATE_SOURCE", &src)
        .args(["self-update", "--to"])
        .arg(&to)
        .output()
        .unwrap();

    assert!(out.status.success());
    assert_eq!(std::fs::read(&to).unwrap(), std::fs::read(BIN).unwrap(), "{}", say(&out));
    assert_eq!(fake.total(), 0, "asked GitHub although a source was configured");
}

#[test]
fn auto_waits_six_hours_between_attempts() {
    let d = scratch("stamp");
    let to = fake_installed(&d, "0.0.1");
    let fake = serve(Spec::good());

    // A fresh stamp: nothing happens.
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    std::fs::write(d.join("auto-update.stamp"), (now - 3600).to_string()).unwrap();
    self_update(&d, &fake, &to, &["--auto"]);
    assert_eq!(fake.total(), 0, "went to GitHub an hour after the last attempt");

    // A stale one: it runs, and the stamp moves to now.
    std::fs::write(d.join("auto-update.stamp"), (now - 7 * 3600).to_string()).unwrap();
    self_update(&d, &fake, &to, &["--auto"]);
    assert_eq!(fake.count("releases/latest"), 1);
    let stamped: u64 = std::fs::read_to_string(d.join("auto-update.stamp")).unwrap().trim().parse().unwrap();
    assert!(stamped >= now, "the stamp was not renewed");

    // And straight away again: the stamp is fresh, so no second request.
    self_update(&d, &fake, &to, &["--auto"]);
    assert_eq!(fake.count("releases/latest"), 1, "a second run inside the window asked again");
}

#[test]
fn a_failed_attempt_still_counts_so_an_offline_machine_does_not_retry_every_session() {
    let d = scratch("stamp-fail");
    let to = fake_installed(&d, "0.0.1");
    let mut spec = Spec::good();
    spec.api_status = 429;
    let fake = serve(spec);

    self_update(&d, &fake, &to, &["--auto"]);
    self_update(&d, &fake, &to, &["--auto"]);

    assert_eq!(fake.count("releases/latest"), 1);
}

#[test]
fn a_live_lock_stops_a_second_update_and_a_stale_one_does_not() {
    let d = scratch("lock");
    let to = fake_installed(&d, "0.0.1");
    let fake = serve(Spec::good());

    // Held by someone who just took it: no request.
    std::fs::write(d.join("auto-update.lock"), "held").unwrap();
    self_update(&d, &fake, &to, &["--auto"]);
    assert_eq!(fake.total(), 0, "ran while another update held the lock");

    // A lock left by a process that died: older than the longest update could take.
    let f = std::fs::File::options().write(true).open(d.join("auto-update.lock")).unwrap();
    f.set_modified(std::time::SystemTime::now() - Duration::from_secs(3600)).unwrap();
    drop(f);
    self_update(&d, &fake, &to, &["--auto"]);
    assert_eq!(fake.count("releases/latest"), 1, "a dead process's lock blocked updates for good");
    assert!(!d.join("auto-update.lock").exists(), "the lock was left behind");
}

fn wait_for(deadline: Duration, what: &str, mut ok: impl FnMut() -> bool) {
    let end = Instant::now() + deadline;
    while Instant::now() < end {
        if ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("timed out after {deadline:?} waiting for {what}");
}

/// The hook returns at once, however slow GitHub is, and the update still happens afterwards.
#[test]
fn the_session_start_hook_starts_the_update_detached_and_does_not_wait_for_it() {
    let d = scratch("hook");
    let to = fake_installed(&d, "0.0.1");
    let mut spec = Spec::good();
    spec.api_delay = Duration::from_secs(10);
    let fake = serve(spec.clone());
    write_config(&d, modern_broker());

    let started = Instant::now();
    let mut child = cmd(&d, Some(&fake))
        .env("AMB_INSTALLED_BINARY", &to)
        .arg("session-start")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(br#"{"session_id":"s1","cwd":"/x"}"#).unwrap();
    // `wait_with_output` reads to EOF on the pipes, so a child that inherited them would hold this
    // call open until it finished: that is the thing being checked.
    let out = child.wait_with_output().unwrap();
    let took = started.elapsed();

    assert!(out.status.success(), "the hook failed: {out:?}");
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("hookSpecificOutput"),
        "the hook's output is not hook JSON: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    // The hook itself takes ~2 s here (a refused relay connection is slow on Windows); the update
    // takes 10 s+ because of the API delay, so anything under 8 s did not wait for it.
    assert!(took < Duration::from_secs(8), "the hook waited for the update: {took:?}");

    // Skip-reason: a deadline-bounded poll for a detached process whose end nothing signals.
    wait_for(Duration::from_secs(60), "the detached update to replace the installed binary", || {
        std::fs::read(&to).map(|b| b == spec.asset).unwrap_or(false)
    });
    assert!(d.join("auto-update.stamp").exists());
    // The detached process is still writing its log and dropping its lock; leave it a quiet directory.
    wait_for(Duration::from_secs(60), "the detached update to finish its log and release its lock", || {
        d.join("self-update.log").exists() && !d.join("auto-update.lock").exists()
    });
}

// ---- clients never get ahead of the broker on a minor version ------------------------------------

/// Run a `self-update` of the release (tag = the crate's version, so a minor ahead of the fake
/// 0.0.1 install) against a broker that reports `broker_version`.
fn minor_update(name: &str, broker_url: &str) -> (PathBuf, Vec<u8>, std::process::Output, Fake) {
    let d = scratch(name);
    write_config(&d, broker_url);
    let to = fake_installed(&d, "0.0.1");
    let before = std::fs::read(&to).unwrap();
    let fake = serve(Spec::good());
    let out = self_update(&d, &fake, &to, &[]);
    (to, before, out, fake)
}

#[test]
fn a_minor_is_held_back_while_the_broker_is_older_and_says_why() {
    let (to, before, out, fake) = minor_update("minor-old", &broker(Some("0.4.9")));
    assert_eq!(std::fs::read(&to).unwrap(), before, "installed a minor ahead of the broker");
    assert_eq!(fake.count("/dl/"), 0, "downloaded what it was not going to install");
    let text = say(&out);
    assert!(text.contains("broker") && text.contains("0.4.9"), "no reason given: {text}");
}

#[test]
fn a_minor_is_installed_once_the_broker_reports_it() {
    for v in ["0.5.0", "0.5.7", "1.0.0"] {
        let url = broker(Some(v));
        let (to, before, out, _) = minor_update(&format!("minor-ok-{v}"), &url);
        assert_ne!(std::fs::read(&to).unwrap(), before, "held back with the broker on {v}: {}", say(&out));
    }
}

#[test]
fn a_minor_is_held_back_when_the_broker_cannot_be_asked_or_names_no_version() {
    for (name, url) in [("down", "http://127.0.0.1:1".to_string()), ("nover", broker(None))] {
        let (to, before, out, _) = minor_update(&format!("minor-{name}"), &url);
        assert_eq!(std::fs::read(&to).unwrap(), before, "{name}: installed without knowing the broker");
        assert!(say(&out).contains("broker"), "{name}: no reason given: {}", say(&out));
    }
}

#[test]
fn a_patch_goes_through_whatever_the_broker_says() {
    for (name, url) in [("down", "http://127.0.0.1:1".to_string()), ("old", broker(Some("0.1.0")))] {
        let d = scratch(&format!("patch-{name}"));
        write_config(&d, &url);
        let to = fake_installed(&d, "0.5.0");
        let other = scratch(&format!("patch-src-{name}"));
        let src = fake_installed(&other, "0.5.1");
        let out = cmd(&d, None)
            .env("AMB_UPDATE_SOURCE", &src)
            .args(["self-update", "--to"])
            .arg(&to)
            .output()
            .unwrap();
        assert!(out.status.success());
        assert_eq!(
            std::fs::read(&to).unwrap(),
            std::fs::read(&src).unwrap(),
            "{name}: a patch was held back: {}",
            say(&out)
        );
    }
}

#[test]
fn an_explicit_source_is_held_to_the_same_rule() {
    let d = scratch("minor-explicit");
    write_config(&d, &broker(Some("0.1.0")));
    let to = fake_installed(&d, "0.0.1");
    let before = std::fs::read(&to).unwrap();
    let out = cmd(&d, None)
        .args(["self-update", "--from", BIN, "--to"])
        .arg(&to)
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(std::fs::read(&to).unwrap(), before, "--from got a minor past the broker");
    assert!(say(&out).contains("broker"), "{}", say(&out));
}

// ---- every --auto attempt leaves a line in self-update.log, and whoami shows a bad recent one -----

fn log_lines(to: &Path) -> Vec<String> {
    std::fs::read_to_string(to.parent().unwrap().join("self-update.log"))
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

fn last_log(to: &Path) -> String {
    log_lines(to).pop().unwrap_or_else(|| panic!("no self-update.log in {}", to.parent().unwrap().display()))
}

#[test]
fn every_auto_outcome_is_logged_with_its_source() {
    let source = format!("github {REPO}");
    // installed
    let d = scratch("log-installed");
    let to = fake_installed(&d, "0.0.1");
    self_update(&d, &serve(Spec::good()), &to, &["--auto"]);
    let l = last_log(&to);
    assert!(l.contains(&format!("| installed 0.0.1 -> {VERSION} |")) && l.ends_with(&source), "{l}");
    let stamp = l.split(" | ").next().unwrap();
    assert!(time::OffsetDateTime::parse(stamp, &time::format_description::well_known::Rfc3339).is_ok(), "{l}");

    // up to date
    let d = scratch("log-current");
    let to = fake_installed(&d, VERSION);
    self_update(&d, &serve(Spec::good()), &to, &["--auto"]);
    assert!(last_log(&to).contains("| up to date |"), "{}", last_log(&to));

    // held back
    let d = scratch("log-held");
    write_config(&d, &broker(Some("0.4.9")));
    let to = fake_installed(&d, "0.0.1");
    self_update(&d, &serve(Spec::good()), &to, &["--auto"]);
    let l = last_log(&to);
    assert!(l.contains(&format!("| held back: broker reports 0.4.9, build needs {}.0 |", &VERSION[..3])), "{l}");

    // skipped (rate limited)
    let d = scratch("log-skipped");
    let to = fake_installed(&d, "0.0.1");
    let mut spec = Spec::good();
    spec.api_status = 429;
    self_update(&d, &serve(spec), &to, &["--auto"]);
    assert!(last_log(&to).contains("| skipped: "), "{}", last_log(&to));

    // failed (hash mismatch)
    let d = scratch("log-failed");
    let to = fake_installed(&d, "0.0.1");
    let mut spec = Spec::good();
    spec.sha_file = format!("{}  {}\n", "0".repeat(64), asset_name());
    self_update(&d, &serve(spec), &to, &["--auto"]);
    assert!(last_log(&to).contains("| failed: "), "{}", last_log(&to));

    // an explicit source is named as the source
    let d = scratch("log-explicit");
    let to = fake_installed(&d, "0.0.1");
    let src = d.join("built.bin");
    std::fs::copy(BIN, &src).unwrap();
    let out = cmd(&d, None)
        .env("AMB_UPDATE_SOURCE", &src)
        .args(["self-update", "--auto", "--to"])
        .arg(&to)
        .output()
        .unwrap();
    assert!(out.status.success());
    let l = last_log(&to);
    assert!(l.contains("| installed 0.0.1 ->") && l.ends_with(&src.display().to_string()), "{l}");
}

#[test]
fn the_log_keeps_only_the_last_200_lines() {
    let d = scratch("log-trunc");
    let to = fake_installed(&d, VERSION);
    let old: Vec<String> = (1..=250).map(|i| format!("2026-01-01T00:00:00Z | up to date | line {i}")).collect();
    std::fs::write(d.join("self-update.log"), old.join("\n") + "\n").unwrap();

    self_update(&d, &serve(Spec::good()), &to, &["--auto"]);

    let lines = log_lines(&to);
    assert_eq!(lines.len(), 200, "not bounded");
    assert!(lines[0].ends_with("line 52"), "kept the wrong end: {}", lines[0]);
    assert!(lines[198].ends_with("line 250") && lines[199].contains("| up to date |"));
}

fn whoami_says(d: &Path, to: &Path) -> String {
    write_config(d, modern_broker());
    let out = cmd(d, None).env("AMB_INSTALLED_BINARY", to).arg("whoami").output().unwrap();
    assert!(out.status.success(), "whoami failed: {}", say(&out));
    String::from_utf8_lossy(&out.stdout).to_string()
}

fn put_log(to: &Path, age: Duration, outcome: &str) {
    let at = time::OffsetDateTime::now_utc() - time::Duration::try_from(age).unwrap();
    let stamp = at.format(&time::format_description::well_known::Rfc3339).unwrap();
    std::fs::write(to.parent().unwrap().join("self-update.log"), format!("{stamp} | {outcome} | github {REPO}\n"))
        .unwrap();
}

#[test]
fn whoami_shows_a_recent_held_back_or_failed_line_and_hides_the_rest() {
    let hour = Duration::from_secs(3600);
    let held = "held back: broker reports 0.4.9, build needs 0.5.0";
    for (name, age, outcome, shown) in [
        ("held", hour, held, true),
        ("failed", hour, "failed: SHA-256 mismatch", true),
        ("old", Duration::from_secs(8 * 24 * 3600), held, false),
        ("fine", hour, "up to date", false),
        ("installed", hour, "installed 0.4.0 -> 0.5.0", false),
    ] {
        let d = scratch(&format!("whoami-{name}"));
        let to = fake_installed(&d, VERSION);
        put_log(&to, age, outcome);
        let text = whoami_says(&d, &to);
        assert_eq!(text.contains(outcome), shown, "{name}: {text}");
    }
    // No log at all: nothing, and no complaint.
    let d = scratch("whoami-none");
    let to = fake_installed(&d, VERSION);
    assert!(!whoami_says(&d, &to).contains("self-update.log"));
}

#[test]
fn whoami_json_keeps_its_keys() {
    let d = scratch("whoami-json");
    let to = fake_installed(&d, VERSION);
    put_log(&to, Duration::from_secs(60), "held back: broker reports 0.4.9, build needs 0.5.0");
    write_config(&d, modern_broker());
    let out = cmd(&d, None).env("AMB_INSTALLED_BINARY", &to).args(["whoami", "--json"]).output().unwrap();
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(v.get("update").is_none(), "the pinned key set grew: {v}");
}

// ---- a release is installed only when its build and its tag are both proven ----------------------
//
// D90 (a): the build must carry a GitHub artifact attestation from this repo's release workflow for
// the tag's own commit, and the tag must carry an SSH signature by the pinned owner key, verified
// here with ssh-keygen, not taken from GitHub's `verified` flag. If either cannot be proven nothing
// is installed; if a tool needed to prove it is not there, the attempt is `skipped`, not `failed`.

const SKIP_GH: &str = "skipped: gh not available to verify the build's attestation";
const SKIP_KEYGEN: &str = "skipped: ssh-keygen not available to verify the release tag's signature";

/// Run one `--auto` attempt against `spec`; return the last log line, whether the install changed,
/// and the fake.
fn attempt(name: &str, spec: Spec) -> (String, bool, Fake) {
    let d = scratch(name);
    let to = fake_installed(&d, "0.0.1");
    let before = std::fs::read(&to).unwrap();
    let fake = serve(spec);
    self_update(&d, &fake, &to, &["--auto"]);
    let changed = std::fs::read(&to).unwrap() != before;
    (last_log(&to), changed, fake)
}

#[test]
fn a_release_with_a_proven_build_and_a_proven_tag_is_installed_and_gh_is_asked_the_right_thing() {
    let (log, changed, fake) = attempt("prov-good", Spec::good());
    assert!(changed, "refused a release that proves both: {log}");
    assert!(log.contains(&format!("| installed 0.0.1 -> {VERSION} |")), "{log}");
    let args = fake.gh_args().expect("gh was never asked to verify");
    let tag = format!("v{VERSION}");
    for want in [
        "attestation verify".to_string(),
        format!("--repo {REPO}"),
        format!("--signer-workflow {REPO}/.github/workflows/release.yml"),
        format!("--source-ref refs/tags/{tag}"),
        "--format json".to_string(),
    ] {
        assert!(args.contains(&want), "gh was run without `{want}`: {args}");
    }
}

#[test]
fn a_build_gh_cannot_verify_is_refused() {
    let mut spec = Spec::good();
    spec.gh = Gh::Fails;
    let (log, changed, fake) = attempt("prov-gh-fails", spec);
    assert!(!changed, "installed a build whose attestation did not verify");
    assert!(log.contains("| failed: ") && log.contains("attestation"), "{log}");
    assert_eq!(fake.exact(&format!("/dl/{}", asset_name())), 1, "the binary is fetched, then refused");
}

#[test]
fn a_build_attested_for_another_commit_than_the_tags_is_refused() {
    let mut spec = Spec::good();
    spec.gh = Gh::AttestsOtherCommit;
    let (log, changed, _) = attempt("prov-commit", spec);
    assert!(!changed, "installed a build attested for a different commit");
    assert!(log.contains("| failed: ") && log.contains("commit"), "{log}");
    assert!(log.contains(OTHER_COMMIT) && log.contains(COMMIT), "does not name both commits: {log}");
}

#[test]
fn without_gh_the_attempt_is_skipped_and_nothing_is_downloaded_or_installed() {
    for (name, gh) in [("missing", Gh::Missing), ("not-logged-in", Gh::NotLoggedIn)] {
        let mut spec = Spec::good();
        spec.gh = gh;
        let (log, changed, fake) = attempt(&format!("prov-nogh-{name}"), spec);
        assert!(!changed, "{name}: installed without proving the attestation");
        assert!(log.contains(&format!("| {SKIP_GH} |")), "{name}: {log}");
        if gh == Gh::Missing {
            assert_eq!(fake.exact(&format!("/dl/{}", asset_name())), 0, "{name}: fetched the binary for nothing");
        }
    }
}

#[test]
fn a_tag_that_is_not_signed_by_the_pinned_key_is_refused() {
    for (name, signing) in [
        ("unsigned", Signing::Unsigned),
        ("lightweight", Signing::Lightweight),
        ("other-key", Signing::OtherKey),
        ("tampered", Signing::Tampered),
        ("wrong-tag", Signing::WrongTag),
    ] {
        let mut spec = Spec::good();
        spec.signing = signing;
        let (log, changed, fake) = attempt(&format!("prov-tag-{name}"), spec);
        assert!(!changed, "{name}: installed a release whose tag is not the owner's");
        assert!(log.contains("| failed: ") && log.contains("signature"), "{name}: {log}");
        assert_eq!(fake.exact(&format!("/dl/{}", asset_name())), 0, "{name}: fetched the binary anyway");
        assert!(fake.gh_args().is_none(), "{name}: asked gh before the tag was proven");
    }
}

#[test]
fn without_ssh_keygen_the_attempt_is_skipped() {
    let mut spec = Spec::good();
    spec.no_ssh_keygen = true;
    let (log, changed, _) = attempt("prov-nokeygen", spec);
    assert!(!changed, "installed without proving the tag's signature");
    assert!(log.contains(&format!("| {SKIP_KEYGEN} |")), "{log}");
}

#[test]
fn an_update_signers_file_that_cannot_be_read_refuses_rather_than_falling_back() {
    let d = scratch("prov-badsigners");
    let to = fake_installed(&d, "0.0.1");
    let before = std::fs::read(&to).unwrap();
    write_config(&d, modern_broker());
    let mut cfg: serde_json::Value =
        serde_json::from_slice(&std::fs::read(d.join(".agent-msg-bus").join("config.json")).unwrap()).unwrap();
    cfg["update_signers"] = serde_json::json!(d.join("no-such-file").display().to_string());
    std::fs::write(d.join(".agent-msg-bus").join("config.json"), cfg.to_string()).unwrap();

    self_update(&d, &serve(Spec::good()), &to, &["--auto"]);

    assert_eq!(std::fs::read(&to).unwrap(), before);
    let l = last_log(&to);
    assert!(l.contains("| failed: ") && l.contains("update_signers"), "{l}");
}
