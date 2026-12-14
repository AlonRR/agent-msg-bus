//! Scratch directories that remove themselves when the test that made them is over.
//!
//! A test names a path under the system temp directory with [`scratch`] and creates it as it did
//! before. The path is recorded on the calling thread; when that thread ends, the directory goes.
//! libtest runs each test on its own thread and joins it before it starts reporting, so by then:
//!
//! - the test body has returned or unwound, so a panicking test is cleaned up too;
//! - a `#[tokio::test]` runtime has been dropped, so the in-process broker tasks (and the SQLite
//!   `Store` they hold open, which Windows will not let go of while a file is open) are gone;
//! - child processes held by a guard struct in the test have been killed by its `Drop`.
//!
//! A removal that fails (a virus scanner or indexer holding a file for a moment) is retried for a
//! few seconds. If it still fails the path is named on stderr, never swallowed and never a test
//! failure: a leftover temp directory is not what the test is about.
//!
//! This file is shared: `tests/common/mod.rs` includes it for the integration tests, and `src/lib.rs`
//! includes it for the unit tests, so it uses `std` only.

#![allow(dead_code)]

use std::cell::RefCell;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

struct Cleanup(RefCell<Vec<PathBuf>>);

impl Drop for Cleanup {
    fn drop(&mut self) {
        for p in self.0.borrow().iter().rev() {
            remove(p);
        }
    }
}

thread_local! {
    static CLEANUP: Cleanup = const { Cleanup(RefCell::new(Vec::new())) };
}

/// `<temp dir>/<name>`, removed (file or directory, with everything under it) when the calling
/// thread ends. Does not create it and does not clear an earlier run's leftovers.
pub fn scratch(name: &str) -> PathBuf {
    // A tokio worker or blocking-pool thread ends when it has idled a while, which can be in the
    // middle of the test: the path would be removed under it. Ask on the test's own thread.
    let thread = std::thread::current();
    assert!(
        !thread.name().is_some_and(|n| n.starts_with("tokio-")),
        "scratch({name}) on a tokio thread ({:?}): call it from the test body instead",
        thread.name()
    );
    let p = std::env::temp_dir().join(name);
    CLEANUP.with(|c| c.0.borrow_mut().push(p.clone()));
    p
}

/// Remove `p` now, retrying a held file for a few seconds. Returns whether it is gone.
pub fn remove(p: &Path) -> bool {
    let mut last = None;
    for _ in 0..50 {
        let r = if p.is_dir() { std::fs::remove_dir_all(p) } else { std::fs::remove_file(p) };
        match r {
            Ok(()) => return true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return true,
            Err(e) => last = Some(e),
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    // Straight to stderr: `eprintln!` is captured per test, and a teardown has no test to show it to.
    let _ = writeln!(std::io::stderr(), "scratch: could not remove {}: {}", p.display(), last.unwrap());
    false
}
