//! Proof, before a GitHub release is installed, that it is the owner's and that this repository's
//! release workflow built it (D90 (a)).
//!
//! Two independent facts, both required:
//!
//! 1. **The tag is the owner's.** The release tag is an annotated tag carrying an SSH signature by a
//!    key pinned in this binary ([`PINNED_SIGNERS`]). The signature is checked here with
//!    `ssh-keygen -Y verify`, over the tag object's payload as GitHub serves it; GitHub's own
//!    `verified: true` is not read. The payload names the tag and the commit, so a signature cannot
//!    be replayed under another tag, and the commit it names is the one the build must be from.
//! 2. **The build is from that commit.** `gh attestation verify` checks the downloaded file against
//!    a GitHub artifact attestation, pinned to this repository, to `.github/workflows/release.yml`
//!    as the signer, and to the ref `refs/tags/<tag>`. The attested source commit in the JSON it
//!    prints is then compared with the commit the signed tag names.
//!
//! A tool that is not there (`gh`, `ssh-keygen`) or a `gh` that is not logged in is not a
//! compromised release: the attempt is a [`Stop::Skip`], nothing is installed, and it is tried
//! again in 6 hours. Everything else that does not prove out is a [`Stop::Refuse`].

use std::ffi::{OsStr, OsString};
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// The principal the pinned key (and any `update_signers` file) is listed under.
pub const SIGNER_PRINCIPAL: &str = "agent-msg-bus-release";

/// The public SSH key that signs this repository's release tags, as an `allowed_signers` file.
///
/// **Where it came from:** the owner's GitHub account, `GET https://api.github.com/users/AlonRR/ssh_signing_keys`
/// (public, no login), the owner's signing key created 5 Oct 2026. It is the key that verifies the
/// `v0.5.1` tag (the unit test below checks the real tag, kept in `tests/fixtures`). Its fingerprint is
/// `SHA256:ixly0QB24QZy4Ov7CTDCHwq72cKO/xmVUjg07hy1LJA`.
///
/// **How to rotate it:** a machine can be pointed at another `allowed_signers` file without a new
/// build with `"update_signers": "<path>"` in its config (one line, principal
/// `agent-msg-bus-release`, `namespaces="git"`). To change the default, replace the key below with
/// the new one from the same endpoint in a release signed by the OLD key, so clients on the old
/// build still accept it; a release signed only by the new key reaches only machines whose config
/// already lists it.
pub const PINNED_SIGNERS: &str = "agent-msg-bus-release namespaces=\"git\" ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIDK66PmKwxI4KbVijt2AXyWrBCq4Q2Um/xcoUWPLiTK9\n";

/// Why an install did not go ahead.
#[derive(Debug, PartialEq, Eq)]
pub enum Stop {
    /// A tool needed to prove the release is not available here: nothing wrong with the release.
    Skip(String),
    /// The release could not be proven. Logged as `failed`.
    Refuse(String),
}

/// How long `gh` or `ssh-keygen` may run: they make one or two network calls at most.
const TOOL_TIMEOUT: Duration = Duration::from_secs(90);

/// `AMB_GH` replaces the `gh` program **for tests only**: nothing else sets it.
pub fn gh_program() -> OsString {
    program("AMB_GH", "gh")
}

/// `AMB_SSH_KEYGEN` replaces the `ssh-keygen` program **for tests only**.
pub fn keygen_program() -> OsString {
    program("AMB_SSH_KEYGEN", "ssh-keygen")
}

fn program(var: &str, default: &str) -> OsString {
    std::env::var_os(var).filter(|v| !v.is_empty()).unwrap_or_else(|| default.into())
}

/// Run `program`, feeding it `stdin`, for at most `timeout`. `Err` is a failure to start it (not
/// found, not executable) or to finish it in time.
fn run(
    program: &OsStr,
    args: &[&OsStr],
    stdin: &[u8],
    timeout: Duration,
) -> std::io::Result<(Option<i32>, Vec<u8>, Vec<u8>)> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut input = child.stdin.take();
    let data = stdin.to_vec();
    // Each pipe is drained on its own thread, so a child that fills one while we wait on another
    // cannot deadlock.
    let feed = std::thread::spawn(move || {
        if let Some(mut i) = input.take() {
            let _ = i.write_all(&data);
        }
    });
    let mut out = child.stdout.take();
    let mut err = child.stderr.take();
    let out_t = std::thread::spawn(move || {
        let mut b = Vec::new();
        if let Some(o) = out.as_mut() {
            let _ = o.read_to_end(&mut b);
        }
        b
    });
    let err_t = std::thread::spawn(move || {
        let mut b = Vec::new();
        if let Some(e) = err.as_mut() {
            let _ = e.read_to_end(&mut b);
        }
        b
    });
    let end = Instant::now() + timeout;
    let status = loop {
        if let Some(s) = child.try_wait()? {
            break s;
        }
        if Instant::now() >= end {
            let _ = child.kill();
            let _ = child.wait();
            return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out"));
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let _ = feed.join();
    Ok((status.code(), out_t.join().unwrap_or_default(), err_t.join().unwrap_or_default()))
}

/// Whether `program` can be started at all. What it answers does not matter (`ssh-keygen` has no
/// `--version`; its usage text and non-zero exit are an answer).
fn available(program: &OsStr, probe: &str) -> bool {
    run(program, &[OsStr::new(probe)], b"", Duration::from_secs(20)).is_ok()
}

/// Both tools are there, or the reason this attempt cannot prove anything. Asked before anything
/// large is downloaded.
pub fn tools_available() -> Result<(), Stop> {
    if !available(&keygen_program(), "-?") {
        return Err(Stop::Skip("ssh-keygen not available to verify the release tag's signature".into()));
    }
    if !available(&gh_program(), "--version") {
        return Err(Stop::Skip("gh not available to verify the build's attestation".into()));
    }
    Ok(())
}

/// The `allowed_signers` text to trust: the file named by `update_signers` in the config when there
/// is one (and a file that cannot be read is a refusal, never a fall back to the pinned key), else
/// [`PINNED_SIGNERS`].
pub fn signers() -> Result<String, Stop> {
    let named = crate::autoupdate::config_value("update_signers");
    match named.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(PINNED_SIGNERS.to_string()),
        Some(path) => std::fs::read_to_string(path)
            .map_err(|e| Stop::Refuse(format!("cannot read the update_signers file {path}: {e}"))),
    }
}

/// The fields of a signed tag's payload (`object`, `type`, `tag` lines, a blank line, the message).
struct Payload {
    object: String,
    kind: String,
    tag: String,
}

fn parse_payload(text: &str) -> Option<Payload> {
    let (mut object, mut kind, mut tag) = (None, None, None);
    for line in text.lines() {
        if line.is_empty() {
            break; // the headers end at the first blank line
        }
        match line.split_once(' ') {
            Some(("object", v)) => object = object.or(Some(v.to_string())),
            Some(("type", v)) => kind = kind.or(Some(v.to_string())),
            Some(("tag", v)) => tag = tag.or(Some(v.to_string())),
            _ => {}
        }
    }
    Some(Payload { object: object?, kind: kind?, tag: tag? })
}

fn is_sha1(s: &str) -> bool {
    s.len() == 40 && s.chars().all(|c| c.is_ascii_hexdigit())
}

/// Prove that `tag_object` (GitHub's `git/tags/<sha>` answer) is `tag`, signed by a key in
/// `signers`, and return the commit it points at. `work` is a folder for the temporary files.
pub fn verify_tag_signature(
    tag: &str,
    tag_object: &serde_json::Value,
    signers: &str,
    work: &Path,
) -> Result<String, Stop> {
    let v = tag_object.get("verification");
    let text = |k: &str| v.and_then(|v| v.get(k)).and_then(|x| x.as_str()).filter(|s| !s.is_empty());
    let (Some(payload), Some(signature)) = (text("payload"), text("signature")) else {
        return Err(Stop::Refuse(format!(
            "the release tag {tag} carries no signature, so it is not the owner's; nothing installed"
        )));
    };
    let parsed = parse_payload(payload)
        .ok_or_else(|| Stop::Refuse(format!("the signed payload of {tag} is not a tag object; nothing installed")))?;
    if parsed.tag != tag || parsed.kind != "commit" || !is_sha1(&parsed.object) {
        return Err(Stop::Refuse(format!(
            "the signature found for {tag} is for another tag or object ({} {}); nothing installed",
            parsed.kind, parsed.tag
        )));
    }

    let signers_file = work.join("allowed_signers");
    let sig_file = work.join("tag.sig");
    std::fs::write(&signers_file, signers)
        .and_then(|()| std::fs::write(&sig_file, signature))
        .map_err(|e| Stop::Refuse(format!("cannot write the signature files in {}: {e}", work.display())))?;
    let args: [&OsStr; 9] = [
        OsStr::new("-Y"),
        OsStr::new("verify"),
        OsStr::new("-n"),
        OsStr::new("git"),
        OsStr::new("-f"),
        signers_file.as_os_str(),
        OsStr::new("-I"),
        OsStr::new(SIGNER_PRINCIPAL),
        OsStr::new("-s"),
    ];
    let mut all: Vec<&OsStr> = args.to_vec();
    all.push(sig_file.as_os_str());
    match run(&keygen_program(), &all, payload.as_bytes(), TOOL_TIMEOUT) {
        Ok((Some(0), _, _)) => Ok(parsed.object),
        Ok((_, out, err)) => {
            let said = format!("{} {}", String::from_utf8_lossy(&out), String::from_utf8_lossy(&err));
            Err(Stop::Refuse(format!(
                "the signature on the release tag {tag} is not by the pinned key (ssh-keygen: {}); nothing installed",
                said.split_whitespace().collect::<Vec<_>>().join(" ")
            )))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err(Stop::Skip("ssh-keygen not available to verify the release tag's signature".into()))
        }
        Err(e) => Err(Stop::Refuse(format!("ssh-keygen could not check the signature on {tag}: {e}"))),
    }
}

/// Whether gh's complaint means "not logged in" (its exit code 4, "gh auth login", or a rejected
/// token) rather than "this file has no valid attestation".
fn not_logged_in(code: Option<i32>, stderr: &str) -> bool {
    code == Some(4) || stderr.contains("gh auth login") || stderr.contains("HTTP 401")
}

/// Prove with `gh attestation verify` that `file` was built by `repo`'s release workflow from
/// `tag` and that the commit it was built from is `commit`.
pub fn verify_attestation(file: &Path, repo: &str, tag: &str, commit: &str) -> Result<(), Stop> {
    let signer = format!("{repo}/.github/workflows/release.yml");
    let source_ref = format!("refs/tags/{tag}");
    let args: Vec<&OsStr> = vec![
        OsStr::new("attestation"),
        OsStr::new("verify"),
        file.as_os_str(),
        OsStr::new("--repo"),
        OsStr::new(repo),
        OsStr::new("--signer-workflow"),
        OsStr::new(&signer),
        OsStr::new("--source-ref"),
        OsStr::new(&source_ref),
        OsStr::new("--format"),
        OsStr::new("json"),
    ];
    let (code, out, err) = match run(&gh_program(), &args, b"", TOOL_TIMEOUT) {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(skip_gh()),
        Err(e) => return Err(Stop::Refuse(format!("gh could not verify the build's attestation: {e}"))),
    };
    let err = String::from_utf8_lossy(&err);
    if not_logged_in(code, &err) {
        return Err(skip_gh());
    }
    if code != Some(0) {
        return Err(Stop::Refuse(format!(
            "the build's attestation did not verify (gh: {}); nothing installed",
            err.split_whitespace().collect::<Vec<_>>().join(" ")
        )));
    }
    check_attestation_json(&out, repo, tag, commit)
}

fn skip_gh() -> Stop {
    Stop::Skip("gh not available to verify the build's attestation".into())
}

/// What `gh attestation verify --format json` printed must say, for every attestation it lists,
/// that the build came from `commit`, on `refs/tags/<tag>`, by `repo`'s `release.yml`. gh was
/// already given those as flags; this reads the answer rather than trusting the exit code alone.
pub fn check_attestation_json(out: &[u8], repo: &str, tag: &str, commit: &str) -> Result<(), Stop> {
    let bad = |why: String| Stop::Refuse(format!("the build's attestation {why}; nothing installed"));
    let v: serde_json::Value =
        serde_json::from_slice(out).map_err(|e| bad(format!("is not readable (gh printed no JSON: {e})")))?;
    let entries = v.as_array().filter(|a| !a.is_empty()).ok_or_else(|| bad("is missing (gh listed none)".into()))?;
    for e in entries {
        let cert = e.pointer("/verificationResult/signature/certificate");
        let field = |k: &str| cert.and_then(|c| c.get(k)).and_then(|x| x.as_str()).unwrap_or("");
        let digest = field("sourceRepositoryDigest");
        if digest != commit {
            return Err(bad(format!(
                "is for commit {} but the signed tag {tag} is commit {commit}",
                if digest.is_empty() { "(none)" } else { digest }
            )));
        }
        if field("sourceRepositoryRef") != format!("refs/tags/{tag}") {
            return Err(bad(format!("is for ref {:?}, not refs/tags/{tag}", field("sourceRepositoryRef"))));
        }
        let signer = format!("https://github.com/{repo}/.github/workflows/release.yml@");
        if !field("buildSignerURI").starts_with(&signer) {
            return Err(bad(format!("was not made by {repo}'s release.yml (signer {:?})", field("buildSignerURI"))));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &str = include_str!("../tests/fixtures/tag-v0.5.1.json");
    const V051_COMMIT: &str = "07f400b86f2423c97f811203cf349c8a99e163f8";

    fn tmp(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("amb-provenance-unit-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn fixture() -> serde_json::Value {
        serde_json::from_str(FIXTURE).unwrap()
    }

    /// The compiled-in key is the one that really signed v0.5.1 (GitHub's own answer for the tag,
    /// saved in tests/fixtures), checked by ssh-keygen as the client does.
    #[test]
    fn the_pinned_key_verifies_the_real_v0_5_1_tag() {
        let d = tmp("real");
        assert_eq!(verify_tag_signature("v0.5.1", &fixture(), PINNED_SIGNERS, &d), Ok(V051_COMMIT.to_string()));
    }

    #[test]
    fn the_real_signature_is_refused_for_another_tag_or_a_changed_payload() {
        let d = tmp("real-bad");
        let wrong_tag = verify_tag_signature("v0.5.2", &fixture(), PINNED_SIGNERS, &d);
        assert!(matches!(wrong_tag, Err(Stop::Refuse(_))), "{wrong_tag:?}");
        let mut changed = fixture();
        let p = changed["verification"]["payload"].as_str().unwrap().replace("1797183800", "1797183801");
        changed["verification"]["payload"] = serde_json::json!(p);
        let r = verify_tag_signature("v0.5.1", &changed, PINNED_SIGNERS, &d);
        assert!(matches!(r, Err(Stop::Refuse(_))), "{r:?}");
    }

    #[test]
    fn the_pinned_text_is_one_allowed_signers_line_for_the_expected_principal_and_namespace() {
        let lines: Vec<&str> = PINNED_SIGNERS.lines().collect();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].starts_with(&format!("{SIGNER_PRINCIPAL} namespaces=\"git\" ssh-ed25519 ")));
    }

    #[test]
    fn a_payload_is_read_from_its_headers_only() {
        let p = parse_payload("object abc\ntype commit\ntag v1.2.3\ntagger x\n\ntag v9.9.9\nobject def\n").unwrap();
        assert_eq!((p.object.as_str(), p.kind.as_str(), p.tag.as_str()), ("abc", "commit", "v1.2.3"));
        assert!(parse_payload("type commit\n").is_none());
    }

    #[test]
    fn the_attestation_json_must_name_the_commit_the_ref_and_the_workflow() {
        let repo = "o/r";
        let json = |digest: &str, r: &str, signer: &str| {
            serde_json::json!([{"verificationResult": {"signature": {"certificate": {
                "sourceRepositoryDigest": digest, "sourceRepositoryRef": r, "buildSignerURI": signer}}}}])
            .to_string()
            .into_bytes()
        };
        let signer = "https://github.com/o/r/.github/workflows/release.yml@refs/tags/v1.0.0";
        let c = "a".repeat(40);
        assert!(check_attestation_json(&json(&c, "refs/tags/v1.0.0", signer), repo, "v1.0.0", &c).is_ok());
        for bad in [
            json(&"b".repeat(40), "refs/tags/v1.0.0", signer),
            json(&c, "refs/heads/main", signer),
            json(&c, "refs/tags/v1.0.0", "https://github.com/o/r/.github/workflows/other.yml@refs/tags/v1.0.0"),
            json(&c, "refs/tags/v1.0.0", "https://github.com/x/r/.github/workflows/release.yml@refs/tags/v1.0.0"),
            b"[]".to_vec(),
            b"not json".to_vec(),
            b"{}".to_vec(),
        ] {
            assert!(
                matches!(check_attestation_json(&bad, repo, "v1.0.0", &c), Err(Stop::Refuse(_))),
                "{}",
                String::from_utf8_lossy(&bad)
            );
        }
    }

    #[test]
    fn only_a_login_problem_counts_as_gh_not_being_available() {
        assert!(not_logged_in(Some(4), ""));
        assert!(not_logged_in(Some(1), "To get started, please run:  gh auth login"));
        assert!(not_logged_in(Some(1), "Error: HTTP 401: Bad credentials"));
        assert!(!not_logged_in(Some(1), "Error: no attestations found"));
        assert!(!not_logged_in(Some(1), "Error: expected SourceRepositoryRef to be refs/tags/v1, got refs/heads/x"));
    }
}
