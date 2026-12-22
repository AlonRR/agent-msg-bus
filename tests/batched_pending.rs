//! `/peers` and `/pending` count the unread mail of many addresses at once. These pin what each
//! address has unread, over every rule that decides it, against lists written out by hand.

mod common;

use agent_msg_bus::store::{NewMessage, Registration, Store};
use common::broker::{dir, start_in, Broker, TOKEN_A, TOKEN_B};
use serde_json::{json, Value};
use std::path::Path;
use time::{Duration, OffsetDateTime};

const SENDER: &str = "machine-a/sender";
const ALICE: &str = "machine-a/alice";
const BOB: &str = "machine-a/bob";
const OLD: &str = "machine-a/old-name";
const NEW: &str = "machine-a/new-name";
const REPO: &str = "machine-a/repo";
const S1: &str = "machine-a/repo.aaaaaaaa";
const S2: &str = "machine-a/repo.bbbbbbbb";
const DONE: &str = "machine-a/done";
const FAR: &str = "machine-b/far";
/// Registered after the mail, its cursor row then removed: no reading position at all.
const LATE: &str = "machine-a/late";

/// `(address, the subjects unread there, oldest first)`. S1 was drained and OLD migrated, so each
/// reads its new owner's mailbox.
const UNREAD: &[(&str, &[&str])] = &[
    (ALICE, &["crew", "all-a", "alice-timer", "alice-timer-pattern", "alice-self"]),
    (BOB, &["crew", "all-a", "alice-shout", "final", "bob-self"]),
    (DONE, &[]),
    (LATE, &["all-a", "alice-shout"]),
    (NEW, &["to-old-unread", "to-new", "all-a", "alice-shout"]),
    (OLD, &["to-old-unread", "to-new", "all-a", "alice-shout"]),
    (REPO, &["s1-unread", "from-repo", "s1-late", "all-a", "alice-shout"]),
    (S1, &["s1-unread", "from-repo", "s1-late", "all-a", "alice-shout"]),
    (S2, &["s2-mail", "all-a", "alice-shout"]),
    (SENDER, &["alice-shout"]),
    (FAR, &["far-mail"]),
];

fn reg(addr: &str) -> Registration {
    let (machine, name) = addr.split_once('/').unwrap();
    Registration {
        addr: addr.into(),
        session_id: format!("sess-{name}"),
        machine: machine.into(),
        repo: name.into(),
        cwd: format!("/w/{name}"),
        pid: 1,
        version: "t".into(),
    }
}

fn send(s: &Store, from: &str, to: &str, kind: &str, subject: &str) -> String {
    let m = NewMessage {
        from: from.into(),
        to: to.into(),
        kind: kind.into(),
        subject: subject.into(),
        body: format!("body of {subject}"),
        reply_to: String::new(),
    };
    s.send(&m).unwrap()
}

/// Build the mail described by `UNREAD` in the database at `db`.
fn world(db: &Path) -> Store {
    let s = Store::open(db.to_str().unwrap()).unwrap();
    for a in [SENDER, ALICE, BOB, OLD, REPO, S1, S2, DONE, FAR] {
        s.register(&reg(a)).unwrap();
    }

    // A drain: what S1 had not read is copied to the repo mailbox, what it had read is not, and the
    // repo mailbox answers to S1 from then on, above S1's floor.
    let now = OffsetDateTime::now_utc();
    let read = send(&s, SENDER, S1, "fyi", "s1-read");
    s.ack(S1, &read).unwrap();
    send(&s, SENDER, S1, "fyi", "s1-unread");
    send(&s, REPO, S1, "fyi", "from-repo"); // its copy is from the repo, to the repo
    s.note_subscription(S1, Some(REPO)).unwrap();
    s.note_subscription(S2, Some(REPO)).unwrap();
    s.note_disconnect(S1, now - Duration::hours(1)).unwrap();
    assert_eq!(s.drain_session(S1, now).unwrap().len(), 2, "precondition: drained");
    send(&s, SENDER, S1, "job", "s1-late");
    send(&s, SENDER, S2, "fyi", "s2-mail");

    // A migration: NEW adopts OLD's reading position, and OLD keeps a stale cursor of its own.
    let read = send(&s, SENDER, OLD, "request", "to-old-read");
    s.ack(OLD, &read).unwrap();
    send(&s, SENDER, OLD, "request", "to-old-unread");
    s.migrate(OLD, NEW).unwrap();
    send(&s, SENDER, NEW, "fyi", "to-new");

    let read = send(&s, SENDER, BOB, "request", "bob-acked");
    s.ack(BOB, &read).unwrap();
    send(&s, SENDER, FAR, "request", "far-mail");
    s.list_add("group/crew", ALICE).unwrap().unwrap();
    s.list_add("group/crew", BOB).unwrap().unwrap();
    send(&s, SENDER, "group/crew", "blocking", "crew");
    send(&s, SENDER, "machine-a/*", "fyi", "all-a");
    send(&s, ALICE, "machine-a/*", "fyi", "alice-shout");

    let gone = send(&s, SENDER, BOB, "request", "withdrawn");
    s.withdraw(&gone, SENDER).unwrap().unwrap();
    let draft = send(&s, SENDER, BOB, "request", "draft");
    let new = NewMessage {
        from: SENDER.into(),
        to: BOB.into(),
        kind: "fyi".into(),
        subject: "final".into(),
        body: "body of final".into(),
        reply_to: String::new(),
    };
    s.replace(&draft, &new, false).unwrap().unwrap();

    send(&s, ALICE, ALICE, "timer", "alice-timer");
    send(&s, ALICE, "machine-a/al*", "timer", "alice-timer-pattern");
    send(&s, BOB, BOB, "fyi", "bob-self");
    send(&s, ALICE, ALICE, "fyi", "alice-self");
    // What a broker that did not deliver self-sends stored: the same row with no `to_self`.
    let old = send(&s, ALICE, ALICE, "fyi", "alice-old-self");
    let changed = rusqlite::Connection::open(db)
        .unwrap()
        .execute("UPDATE messages SET to_self = NULL WHERE id = ?1", [&old])
        .unwrap();
    assert_eq!(changed, 1);

    // Everything DONE was sent is acked, so its cursor is past every other one.
    let last = send(&s, SENDER, DONE, "fyi", "done-last");
    s.ack(DONE, &last).unwrap();

    // Registration gives an address a cursor, so this one's is removed: it reads from the start.
    s.register(&reg(LATE)).unwrap();
    let changed = rusqlite::Connection::open(db).unwrap().execute("DELETE FROM cursors WHERE addr = ?1", [LATE]).unwrap();
    assert_eq!(changed, 1);
    s
}

fn subjects(s: &Store, addr: &str) -> Vec<String> {
    s.pending_for(addr).unwrap().into_iter().map(|m| m.subject).collect()
}

#[test]
fn each_address_has_the_unread_mail_written_out_above() {
    let d = dir();
    let s = world(&d.join("bus.db"));
    for (addr, want) in UNREAD {
        assert_eq!(subjects(&s, addr), *want, "{addr}");
    }
}

/// The same lists from one call for every address at once, out of roster order.
#[test]
fn one_pass_over_all_the_addresses_gives_each_the_same_list() {
    let d = dir();
    let s = world(&d.join("bus.db"));
    let addrs: Vec<&str> = UNREAD.iter().rev().map(|(a, _)| *a).collect();
    let mut got: Vec<Vec<String>> = vec![Vec::new(); addrs.len()];
    let mut bodies = Vec::new();
    s.pending_each(&addrs, false, &mut |i, m| {
        got[i].push(m.subject.clone());
        bodies.push(m.body.clone());
    })
    .unwrap();
    for (addr, got) in addrs.iter().zip(&got) {
        let (_, want) = UNREAD.iter().find(|(a, _)| a == addr).unwrap();
        assert_eq!(got, want, "{addr}");
    }
    assert!(bodies.iter().all(String::is_empty), "asked for no bodies");
    assert_eq!(s.pending_for(BOB).unwrap().last().unwrap().body, "body of bob-self");
}

fn served() -> (Broker, Store) {
    let d = dir();
    let s = world(&d.join("bus.db"));
    (start_in(d, &[]), s)
}

#[test]
fn peers_counts_each_address_as_before() {
    let (b, _s) = served();
    let (code, v) = b.get(TOKEN_A, "/peers?all=1");
    assert_eq!(code, 200, "{v}");
    // OLD and S1 are aliases now, so they are names on their owner's row and no row of their own.
    let row = |addr: &str, pending: usize, aliases: &[&str]| {
        let (machine, name) = addr.split_once('/').unwrap();
        // NEW's row is the one `migrate` made: it has no session behind it.
        let made = addr == NEW;
        json!({
            "addr": addr, "machine": machine, "live": false, "pending": pending, "aliases": aliases,
            "version": if made { "" } else { "t" },
            "repo": if made { "" } else { name },
            "cwd": if made { String::new() } else { format!("/w/{name}") },
        })
    };
    let want = json!([
        row(ALICE, 5, &[]),
        row(BOB, 5, &[]),
        row(DONE, 0, &[]),
        row(LATE, 2, &[]),
        row(NEW, 4, &[OLD]),
        row(REPO, 5, &[S1]),
        row(S2, 3, &[]),
        row(SENDER, 1, &[]),
        row(FAR, 1, &[]),
    ]);
    assert_eq!(v["known"], want);
    assert_eq!(v["live"], json!([]));
}

/// The rows of `/pending`, without the registration time, which only has to be there.
fn pending(b: &Broker, token: &str, path: &str) -> Vec<Value> {
    let (code, v) = b.get(token, path);
    assert_eq!(code, 200, "{v}");
    let mut rows = v["addresses"].as_array().unwrap().clone();
    for r in &mut rows {
        assert!(r.as_object_mut().unwrap().remove("registered_at").is_some(), "{r}");
    }
    rows
}

#[test]
fn pending_reports_each_address_as_before() {
    let (b, s) = served();
    // The row for `addr`, from the subjects it counts: their number, the oldest's time and the
    // newest's id.
    let row = |addr: &str, subjects: &[&str], kinds: &[&str]| {
        let all = s.pending_for(addr).unwrap();
        let find = |subject: &str| all.iter().find(|m| m.subject == subject).unwrap();
        let name = addr.split_once('/').unwrap().1;
        let made = addr == NEW;
        json!({
            "address": addr,
            "session_id": if made { Value::Null } else { json!(format!("sess-{name}")) },
            "cwd": if made { Value::Null } else { json!(format!("/w/{name}")) },
            "pending": subjects.len(),
            "kinds": kinds,
            "oldest_ts": find(subjects[0]).ts,
            "newest_id": find(subjects[subjects.len() - 1]).id,
            "subscribed": false,
        })
    };

    // The waking kinds only.
    assert_eq!(
        pending(&b, TOKEN_A, "/pending"),
        vec![
            row(ALICE, &["crew", "alice-timer", "alice-timer-pattern"], &["blocking", "timer"]),
            row(BOB, &["crew"], &["blocking"]),
            row(NEW, &["to-old-unread"], &["request"]),
            row(REPO, &["s1-late"], &["job"]),
        ]
    );
    // Every kind: each address's whole unread list, DONE left out.
    let every = "/pending?kinds=fyi,request,blocking,timer,job";
    let fyi = &["fyi"][..];
    let want = |addr: &str, kinds: &[&str]| {
        let (_, unread) = UNREAD.iter().find(|(a, _)| *a == addr).unwrap();
        row(addr, unread, kinds)
    };
    assert_eq!(
        pending(&b, TOKEN_A, every),
        vec![
            want(ALICE, &["blocking", "fyi", "timer"]),
            want(BOB, &["blocking", "fyi"]),
            want(LATE, fyi),
            want(NEW, &["fyi", "request"]),
            want(REPO, &["fyi", "job"]),
            want(S2, fyi),
            want(SENDER, fyi),
        ]
    );
    assert_eq!(pending(&b, TOKEN_B, every), vec![want(FAR, &["request"])]);
}
