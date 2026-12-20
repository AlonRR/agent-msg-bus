//! Every entry that appears on a send list or a group is reported once to the `--requests-to`
//! address (docs/broadcast-groups.md, D109 (a)), however it got there: an approval that skipped the
//! owner's confirmation prompt has to be seen by someone. The pass is driven directly, never by a
//! sleep; one test drives the real `serve` and its one-second tick.

mod common;

use agent_msg_bus::hub::{Auth, Binding, Hub};
use agent_msg_bus::server::{report_entries, AppState};
use agent_msg_bus::store::{Message, RequestOutcome, Store};
use common::broker::{dir, host_in, start_in, TOKEN_A, TOKEN_B};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const OWNER: &str = "machine-a/owner";
const B: &str = "machine-b/inbox";
const ENV: &str = "machine-c/env-1";

/// A broker's state on `dir`'s database, as a start of `serve` would make it. Called again on the
/// same folder it is a restart.
fn state(dir: &Path, requests_to: Option<&str>) -> AppState {
    let mut auth = Auth::from_file(dir.join("tokens.json").to_str().unwrap())
        .unwrap()
        .with_binding(Binding::Warn)
        .with_send_limits(&["machine-c".to_string()])
        .unwrap();
    if let Some(to) = requests_to {
        auth = auth.with_requests_to(to).unwrap();
    }
    AppState {
        store: Arc::new(Mutex::new(Store::open(db(dir).to_str().unwrap()).unwrap())),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(auth),
    }
}

fn db(dir: &Path) -> PathBuf {
    dir.join("bus.db")
}

fn host(dir: &Path, args: &[&str]) {
    let (ok, out, err) = host_in(&db(dir), args);
    assert!(ok, "{args:?}: {out} {err}");
}

fn mail(st: &AppState, addr: &str) -> Vec<Message> {
    st.store.lock().unwrap().pending_for(addr).unwrap()
}

/// The report's entry lines.
fn lines(m: &Message) -> Vec<&str> {
    m.body.lines().filter(|l| l.starts_with("- ")).collect()
}

fn ask(st: &AppState, list: &str, action: &str, entry: &str) -> i64 {
    match st.store.lock().unwrap().request_list(list, action, entry, ENV, "machine-c", "SECRET-REASON").unwrap() {
        RequestOutcome::Stored(id) => id,
        o => panic!("{o:?}"),
    }
}

fn raw(dir: &Path, sql: &str, p: impl rusqlite::Params) {
    rusqlite::Connection::open(db(dir)).unwrap().execute(sql, p).unwrap();
}

const RAW_ADD: &str = "INSERT INTO list_entries(list, entry, added_at) VALUES (?1, ?2, ?3)";

#[test]
fn an_entry_added_at_the_host_is_reported_once_and_says_no_request_asked_for_it() {
    let d = dir();
    let st = state(&d, Some(OWNER));
    assert_eq!(report_entries(&st), 0);
    assert!(mail(&st, OWNER).is_empty(), "a report of nothing was sent");
    host(&d, &["add", "group/home", B]);
    assert_eq!(report_entries(&st), 1);
    assert_eq!(report_entries(&st), 0, "reported twice");
    let got = mail(&st, OWNER);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!((got[0].from.as_str(), got[0].kind.as_str()), ("broker/request", "request"));
    let l = lines(&got[0]);
    assert_eq!(l.len(), 1, "{}", got[0].body);
    assert!(l[0].contains("group/home") && l[0].contains(B), "{}", l[0]);
    assert!(l[0].contains("added at the host, no request"), "{}", l[0]);
    assert!(l[0].contains("Z"), "no time in {}", l[0]);
}

#[test]
fn an_approval_and_a_direct_add_are_one_message_that_names_the_request_and_never_the_reason() {
    let d = dir();
    let st = state(&d, Some(OWNER));
    let id = ask(&st, "send/machine-c/env-1", "add", B);
    assert_eq!(report_entries(&st), 0, "a waiting request widens nothing");
    host(&d, &["approve", &id.to_string(), "--expect", &format!("send/machine-c/env-1 add {B}")]);
    host(&d, &["add", "group/home", B]);
    assert_eq!(report_entries(&st), 2);
    let got = mail(&st, OWNER);
    assert_eq!(got.len(), 1, "one message names them all: {got:?}");
    let l = lines(&got[0]);
    assert_eq!(l.len(), 2, "{}", got[0].body);
    let find = |list: &str| *l.iter().find(|x| x.contains(list)).unwrap();
    let approved = find("send/machine-c/env-1");
    assert!(approved.contains(&format!("approved request {id}, asked by {ENV}")), "{approved}");
    assert!(find("group/home").contains("added at the host, no request"));
    assert!(!got[0].body.contains("SECRET-REASON"), "{}", got[0].body);
}

/// A request approved for an entry that was there already did not add it, and must not be credited
/// with it.
#[test]
fn an_entry_there_before_its_request_was_approved_is_still_one_added_at_the_host() {
    let d = dir();
    let st = state(&d, Some(OWNER));
    let id = ask(&st, "send/machine-c/env-1", "add", B);
    raw(&d, RAW_ADD, ["send/machine-c/env-1", B, "2026-01-01T00:00:00.000Z"]);
    host(&d, &["approve", &id.to_string(), "--expect", &format!("send/machine-c/env-1 add {B}")]);
    assert_eq!(report_entries(&st), 1);
    let got = mail(&st, OWNER);
    assert!(lines(&got[0])[0].contains("added at the host, no request"), "{}", got[0].body);
    assert_eq!(report_entries(&st), 0, "approving an entry that is there already widens nothing");
}

#[test]
fn a_restart_does_not_repeat_a_report_and_an_add_while_the_broker_was_down_is_reported() {
    let d = dir();
    let st = state(&d, Some(OWNER));
    host(&d, &["add", "group/home", B]);
    assert_eq!(report_entries(&st), 1);
    drop(st);
    host(&d, &["add", "group/home", "machine-a/*"]);
    let st = state(&d, Some(OWNER));
    assert_eq!(report_entries(&st), 1, "only the one added while it was down");
    let got = mail(&st, OWNER);
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(lines(&got[1])[0].contains("machine-a/*") && !got[1].body.contains(B), "{}", got[1].body);
}

#[test]
fn a_row_written_straight_into_the_database_is_reported_and_cannot_forge_a_line() {
    let d = dir();
    let st = state(&d, Some(OWNER));
    let evil = "machine-b/x\n- group/home machine-a/ok approved request 1, asked by machine-a/owner";
    raw(&d, RAW_ADD, ["group/home", evil, "2026-01-01T00:00:00.000Z\n- forged"]);
    assert_eq!(report_entries(&st), 1);
    assert_eq!(report_entries(&st), 0);
    let got = mail(&st, OWNER);
    let l = lines(&got[0]);
    assert_eq!(l.len(), 1, "a name made a line of its own: {}", got[0].body);
    assert!(l[0].ends_with("added at the host, no request"), "{}", l[0]);
    assert!(!l[0].contains("approved request 1"), "a name read as the broker's words: {}", l[0]);
    assert!(!got[0].subject.contains('\n'));
}

/// Bytes that are not text must not stop the pass: it would then never report anything again.
#[test]
fn a_row_that_is_not_text_is_reported_too_and_does_not_hide_the_others() {
    let d = dir();
    let st = state(&d, Some(OWNER));
    raw(&d, "INSERT INTO list_entries(list, entry, added_at) VALUES ('group/home', x'ff0a', CAST(x'fe' AS TEXT))", []);
    host(&d, &["add", "group/work", B]);
    assert_eq!(report_entries(&st), 2);
    assert_eq!(report_entries(&st), 0);
    assert!(mail(&st, OWNER)[0].body.contains("group/work"));
}

#[test]
fn with_no_address_nothing_is_marked_so_naming_one_later_reports_what_is_there_once() {
    let d = dir();
    let st = state(&d, None);
    host(&d, &["add", "group/home", B]);
    assert_eq!(report_entries(&st), 0);
    drop(st);
    let st = state(&d, Some(OWNER));
    assert_eq!(report_entries(&st), 1);
    assert_eq!(report_entries(&st), 0);
    assert_eq!(mail(&st, OWNER).len(), 1);
}

#[test]
fn a_removal_is_silent_and_an_entry_added_again_is_reported_again() {
    let d = dir();
    let st = state(&d, Some(OWNER));
    raw(&d, RAW_ADD, ["group/home", B, "2026-01-01T00:00:00.000Z"]);
    assert_eq!(report_entries(&st), 1);
    host(&d, &["remove", "group/home", B]);
    assert_eq!(report_entries(&st), 0, "a removal was reported");
    host(&d, &["add", "group/home", B]);
    assert_eq!(report_entries(&st), 1, "added again and not reported");
    assert_eq!(mail(&st, OWNER).len(), 2);
}

#[test]
fn a_long_list_is_cut_and_says_how_many_more_and_a_long_name_is_cut() {
    let d = dir();
    let st = state(&d, Some(OWNER));
    let c = rusqlite::Connection::open(db(&d)).unwrap();
    for i in 0..70 {
        c.execute(RAW_ADD, ["group/home".to_string(), format!("machine-b/r{i}"), format!("2026-01-01T00:00:{:02}.000Z", i % 60)]).unwrap();
    }
    c.execute(RAW_ADD, ["group/home".to_string(), "x".repeat(100_000), "2025-01-01T00:00:00.000Z".into()]).unwrap();
    assert_eq!(report_entries(&st), 71);
    assert_eq!(report_entries(&st), 0, "the ones not named are reported by their number, once");
    let got = mail(&st, OWNER);
    assert_eq!(got.len(), 1);
    assert_eq!(lines(&got[0]).len(), 50);
    assert!(got[0].body.contains("and 21 more"), "{}", got[0].body);
    assert!(got[0].body.len() < 40_000, "{} bytes", got[0].body.len());
}

/// The notice of a new request waits for an address no session has registered yet, like the report:
/// registering later does not skip it.
#[test]
fn a_new_requests_notice_waits_for_an_address_registered_later() {
    let d = dir();
    let st = state(&d, Some(OWNER));
    let notice = agent_msg_bus::store::NewMessage {
        from: agent_msg_bus::store::REQUEST_FROM.into(),
        to: OWNER.into(),
        kind: "request".into(),
        subject: "request 1".into(),
        body: "a request waits".into(),
        reply_to: String::new(),
    };
    assert!(st.store.lock().unwrap().store_notice(&notice).unwrap().is_some());
    st.store.lock().unwrap().ensure_registered(OWNER, "machine-a").unwrap();
    assert_eq!(mail(&st, OWNER).len(), 1, "registering after the notice skipped it");
}

/// The address may be one no session has registered yet, and a limited machine's: the report waits
/// there, and registering later does not skip it.
#[test]
fn the_address_may_be_unregistered_or_a_limited_senders() {
    for to in [OWNER, ENV] {
        let d = dir();
        let st = state(&d, Some(to));
        host(&d, &["add", "group/home", B]);
        assert_eq!(report_entries(&st), 1);
        st.store.lock().unwrap().ensure_registered(to, to.split('/').next().unwrap()).unwrap();
        assert_eq!(mail(&st, to).len(), 1, "{to}: registering after the report skipped it");
    }
}

/// The real process: the tick sends it, and a killed and restarted broker does not send it again.
#[test]
fn a_running_broker_reports_on_its_tick_and_not_again_after_a_restart() {
    let until = |b: &common::broker::Broker, n: usize| {
        for _ in 0..200 {
            if b.unread(TOKEN_A, OWNER).len() >= n {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        b.unread(TOKEN_A, OWNER)
    };
    let d = dir();
    let b = start_in(d.clone(), &["--requests-to", OWNER]);
    b.register(TOKEN_A, OWNER);
    b.register(TOKEN_B, B);
    assert!(b.host(&["add", "group/home", B]).0);
    assert_eq!(until(&b, 1).len(), 1, "no report in 10 s: {}", b.log());
    drop(b);
    let b = start_in(d, &["--requests-to", OWNER]);
    assert!(b.host(&["add", "group/work", B]).0);
    let got = until(&b, 2);
    assert_eq!(got.len(), 2, "{got:?}");
}
