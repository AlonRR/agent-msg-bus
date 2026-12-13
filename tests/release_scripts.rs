//! The release-automation scripts' own tests, run by `cargo test` so they are not a separate step to
//! remember. Linux only: they need bash, ssh-keygen, python3 and a Unix loopback. Each script's
//! behaviour is described in its header; the design is docs/broker-auto-update.md.
#![cfg(target_os = "linux")]

fn run(script: &str) {
    let path = format!("{}/scripts/{script}", env!("CARGO_MANIFEST_DIR"));
    let out = std::process::Command::new("bash")
        .arg(&path)
        .env("AMB_REAL_BIN", env!("CARGO_BIN_EXE_agent-msg-bus"))
        .output()
        .expect("bash runs");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{script}:\n{stdout}{}", String::from_utf8_lossy(&out.stderr));
    assert!(!stdout.contains("SKIPPED"), "{script} skipped a case: {stdout}");
}

#[test]
fn check_release_passes_its_own_tests() {
    run("test-check-release.sh");
}

#[test]
fn broker_roundtrip_passes_its_own_tests_against_a_real_broker() {
    run("test-broker-roundtrip.sh");
}

#[test]
fn run_window_passes_its_own_tests() {
    run("test-run-window.sh");
}
