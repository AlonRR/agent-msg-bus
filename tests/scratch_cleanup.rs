//! The scratch helper the other tests lean on: a directory it names is gone once the test thread
//! ends, whether the test returned or panicked. Each case runs the "test" on a thread of its own, as
//! libtest does, and looks at the path after joining it.

mod common;

use std::path::Path;

fn make(path: &Path) {
    std::fs::create_dir_all(path.join("sub")).unwrap();
    std::fs::write(path.join("sub").join("f.db"), b"x").unwrap();
}

#[test]
fn a_scratch_directory_is_gone_when_its_test_thread_ends() {
    let name = format!("amb-scratchcheck-ok-{}", std::process::id());
    let p = std::thread::spawn(move || {
        let p = common::scratch(&name);
        make(&p);
        assert!(p.exists());
        p
    })
    .join()
    .unwrap();
    assert!(!p.exists(), "{} was left behind", p.display());
}

#[test]
fn a_scratch_directory_is_gone_when_its_test_panics() {
    let name = format!("amb-scratchcheck-panic-{}", std::process::id());
    let (tx, rx) = std::sync::mpsc::channel();
    let r = std::thread::spawn(move || {
        let p = common::scratch(&name);
        make(&p);
        tx.send(p).unwrap();
        panic!("the test failed on purpose");
    })
    .join();
    assert!(r.is_err());
    let p = rx.recv().unwrap();
    assert!(!p.exists(), "{} was left behind", p.display());
}

#[test]
fn a_scratch_file_is_removed_too_and_a_missing_path_is_fine() {
    let name = format!("amb-scratchcheck-file-{}", std::process::id());
    let p = std::thread::spawn(move || {
        let p = common::scratch(&name);
        std::fs::write(&p, b"x").unwrap();
        let _never_made = common::scratch(&format!("{name}-never-made"));
        p
    })
    .join()
    .unwrap();
    assert!(!p.exists(), "{} was left behind", p.display());
}

/// A tokio worker or blocking-pool thread outlives nothing useful: it ends when it has been idle for
/// a while, which can be in the middle of the test that asked for the directory. So the helper
/// refuses to record a path there, loudly, rather than remove it under a running test.
#[test]
fn a_scratch_path_asked_for_on_a_tokio_thread_is_refused() {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
    let r = rt.block_on(async { tokio::task::spawn_blocking(|| common::scratch("amb-scratchcheck-tokio")).await });
    assert!(r.is_err(), "scratch() on a tokio blocking thread should have panicked");
}
