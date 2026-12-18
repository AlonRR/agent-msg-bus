//! Broadcast groups (docs/broadcast-groups.md): a send to `group/<name>` reaches the members the
//! owner listed, as they were when it was sent. Over a real `serve`, with the host commands run on
//! its database file while it runs, so a change is seen without a restart.

mod common;

use common::broker::*;
use serde_json::{json, Value};

const A: &str = "machine-a/sender";
const B: &str = "machine-b/inbox";
const C: &str = "machine-c/inbox";

/// A broker with the three machines' mailboxes registered and `group/home` holding machine-b's.
fn rig() -> Broker {
    let b = start(&[]);
    b.register(TOKEN_A, A);
    b.register(TOKEN_B, B);
    b.register(TOKEN_C, C);
    b
}

fn add(b: &Broker, list: &str, entry: &str) {
    let (ok, out, err) = b.host(&["add", list, entry]);
    assert!(ok, "group add {list} {entry}: {out} {err}");
}

fn id_of(v: &Value) -> String {
    v["id"].as_str().unwrap_or_else(|| panic!("no id in {v}")).to_string()
}

#[test]
fn an_unknown_group_is_refused_and_nothing_is_stored() {
    let b = rig();
    let before = b.stored();
    let (c, v) = b.send(TOKEN_A, A, "group/nobody", "s");
    assert_eq!(c, 400, "{v}");
    assert!(v["error"].as_str().unwrap().contains("group/nobody"), "{v}");
    assert_eq!(b.stored(), before, "something was stored for an unknown group");
}

#[test]
fn an_empty_group_is_refused_and_nothing_is_stored() {
    let b = rig();
    add(&b, "group/home", B);
    assert!(b.host(&["remove", "group/home", B]).0);
    let before = b.stored();
    let (c, v) = b.send(TOKEN_A, A, "group/home", "s");
    assert_eq!(c, 400, "{v}");
    assert_eq!(b.stored(), before);
}

#[test]
fn a_member_receives_a_non_member_does_not_and_the_reply_says_group() {
    let b = rig();
    add(&b, "group/home", B); // added while the broker runs: no restart
    let (c, v) = b.send(TOKEN_A, A, "group/home", "hello");
    assert_eq!(c, 200, "{v}");
    assert_eq!(v["group"], true, "the reply must say it was a group send: {v}");
    assert_eq!(v["recipient_known"], true, "{v}");
    assert_eq!(b.unread(TOKEN_B, B), ["hello"]);
    assert!(b.unread(TOKEN_C, C).is_empty(), "a non-member received a broadcast");
    let (_, log) = b.get(TOKEN_B, &format!("/messages?addr={B}&limit=10"));
    assert_eq!(log["messages"][0]["to"], "group/home", "the delivered message names the group: {log}");
    assert!(log["messages"][0].get("group_members").is_none(), "the member list is shown to nobody: {log}");
}

#[test]
fn a_plain_send_does_not_say_group() {
    let b = rig();
    let (_, v) = b.send(TOKEN_A, A, B, "plain");
    assert!(v.get("group").is_none(), "{v}");
}

#[test]
fn a_late_joiner_gets_no_old_mail_and_a_leaver_keeps_what_was_sent() {
    let b = rig();
    add(&b, "group/home", B);
    b.send(TOKEN_A, A, "group/home", "before");
    add(&b, "group/home", C);
    assert!(b.unread(TOKEN_C, C).is_empty(), "a late joiner was handed an old broadcast");
    assert!(b.host(&["remove", "group/home", B]).0);
    assert_eq!(b.unread(TOKEN_B, B), ["before"], "a leaver lost what was sent while it was a member");
    b.send(TOKEN_A, A, "group/home", "after");
    assert_eq!(b.unread(TOKEN_C, C), ["after"]);
    assert_eq!(b.unread(TOKEN_B, B), ["before"], "a leaver received a later broadcast");
}

#[test]
fn a_pattern_member_reaches_every_matching_mailbox() {
    let b = rig();
    b.register(TOKEN_B, "machine-b/other");
    add(&b, "group/b", "machine-b/*");
    b.send(TOKEN_A, A, "group/b", "wide");
    assert_eq!(b.unread(TOKEN_B, B), ["wide"]);
    assert_eq!(b.unread(TOKEN_B, "machine-b/other"), ["wide"]);
    assert!(b.unread(TOKEN_C, C).is_empty());
}

#[test]
fn members_are_repo_addresses_or_patterns_never_session_addresses_or_groups() {
    let b = rig();
    for (list, entry) in [
        ("group/home", "machine-b/inbox.0123abcd"), // a session address
        ("group/home", "group/other"),              // another group
        ("group/home", "inbox"),                    // no machine
        ("group/home", "machine-b/in box"),         // whitespace
        ("group/ho me", B),                         // not a list name
        ("other/home", B),                          // not a list
        ("group/home", "machine-b/a/b"),            // two slashes
    ] {
        let (ok, out, err) = b.host(&["add", list, entry]);
        assert!(!ok, "{list} {entry} was accepted: {out}");
        assert!(!err.is_empty(), "no reason given for {list} {entry}");
    }
    let (_, out, _) = b.host(&["list"]);
    assert!(out.contains("no entries"), "{out}");
}

#[test]
fn a_wildcard_send_does_not_reach_a_group_and_nothing_can_be_a_mailbox_named_group() {
    let b = rig();
    add(&b, "group/home", B);
    // Nothing can hold an address under `group/`: not registered, not migrated into, not sent as.
    for (path, body) in [
        ("/register", json!({"addr": "group/home"})),
        ("/send", json!({"from": "group/home", "to": B, "kind": "fyi", "subject": "s"})),
        ("/timer", json!({"from": "group/home", "to": B, "kind": "fyi", "subject": "s", "in_secs": 60})),
        ("/migrate", json!({"from": B, "to": "group/home"})),
        ("/migrate", json!({"from": "group/home", "to": B})),
    ] {
        let (c, v) = b.post(TOKEN_A, path, body);
        assert_eq!(c, 403, "{path}: {v}");
        assert!(v["error"].as_str().unwrap().contains("group"), "{v}");
    }
    // `*/*` reaches mailboxes, and a mailbox is never `group/..`: the group is not in the roster.
    let (_, peers) = b.get(TOKEN_A, "/peers?all=1");
    assert!(peers["known"].as_array().unwrap().iter().all(|p| !p["addr"].as_str().unwrap().starts_with("group/")));
    let (c, v) = b.send(TOKEN_A, A, "*/*", "everyone");
    assert_eq!(c, 200, "{v}");
    assert_eq!(b.unread(TOKEN_B, B), ["everyone"]);
    // And a wildcard cannot name a group.
    let (c, _) = b.send(TOKEN_A, A, "group/*", "s");
    assert_eq!(c, 400);
}

#[test]
fn a_tokens_file_with_a_machine_called_group_ends_the_start() {
    let d = dir();
    std::fs::write(d.join("tokens.json"), r#"{"machine-a":"group-test-token-a","group":"group-test-token-g"}"#).unwrap(); // secret-gate: allow
    let why = refuses_to_start(&d, &[], true);
    assert!(why.contains("group") && why.contains("reserved"), "{why}");
}

#[test]
fn a_group_message_is_never_an_orphan() {
    let b = rig();
    add(&b, "group/home", B);
    let (_, v) = b.send(TOKEN_A, A, "group/home", "s");
    let (c, o) = b.get(TOKEN_A, "/orphans");
    assert_eq!(c, 200);
    assert!(o["orphans"].as_array().unwrap().is_empty(), "a group message read as an orphan: {o}");
    let (c, d) = b.post(TOKEN_A, "/orphans/delete", json!({"id": id_of(&v)}));
    assert_eq!(c, 409, "an orphan delete took a group message: {d}");
    assert_eq!(v["recipient_known"], true, "{v}");
}

#[test]
fn the_pending_feed_counts_a_group_message_for_its_members() {
    let b = rig();
    add(&b, "group/home", B);
    b.post(TOKEN_A, "/send", json!({"from": A, "to": "group/home", "kind": "request", "subject": "wake"}));
    let (c, p) = b.get(TOKEN_B, "/pending?machine=machine-b");
    assert_eq!(c, 200, "{p}");
    let rows = p["addresses"].as_array().unwrap();
    assert!(rows.iter().any(|r| r["address"] == B && r["pending"] == 1), "{p}");
}

// ---- ack, receipt, withdraw, replace -------------------------------------------

#[test]
fn a_receipt_is_sent_when_a_member_acks_and_a_withdraw_is_refused_after() {
    let b = rig();
    add(&b, "group/home", B);
    let (_, sent) = b.post(
        TOKEN_A,
        "/send",
        json!({"from": A, "to": "group/home", "kind": "fyi", "subject": "r", "receipt": true}),
    );
    let id = id_of(&sent);
    let (c, st) = b.get(TOKEN_A, &format!("/status?id={id}&from={A}"));
    assert_eq!((c, st["state"].as_str()), (200, Some("unread")), "{st}");
    assert_eq!(b.post(TOKEN_B, "/ack", json!({"addr": B, "up_to_id": id})).0, 200);
    let (c, st) = b.get(TOKEN_A, &format!("/status?id={id}&from={A}"));
    assert_eq!((c, st["state"].as_str()), (200, Some("acked")), "{st}");
    let (c, w) = b.post(TOKEN_A, "/withdraw", json!({"from": A, "id": id}));
    assert_eq!(c, 409, "a group message was withdrawn after a member acked it: {w}");
    assert!(b.unread(TOKEN_A, A).iter().any(|s| s.starts_with("receipt:")), "no receipt reached the sender");
}

#[test]
fn a_group_message_can_be_withdrawn_until_a_member_acks() {
    let b = rig();
    add(&b, "group/home", B);
    let (_, sent) = b.send(TOKEN_A, A, "group/home", "oops");
    let (c, w) = b.post(TOKEN_A, "/withdraw", json!({"from": A, "id": id_of(&sent)}));
    assert_eq!(c, 200, "{w}");
    assert!(b.unread(TOKEN_B, B).is_empty(), "a withdrawn broadcast is still unread");
}

#[test]
fn a_replacement_takes_the_members_as_they_are_when_it_is_sent() {
    let b = rig();
    add(&b, "group/home", B);
    let (_, sent) = b.send(TOKEN_A, A, "group/home", "v1");
    add(&b, "group/home", C);
    let (c, r) = b.post(
        TOKEN_A,
        "/replace",
        json!({"from": A, "to": "group/home", "kind": "fyi", "subject": "v2", "replaces": id_of(&sent)}),
    );
    assert_eq!(c, 200, "{r}");
    assert_eq!(r["group"], true, "{r}");
    assert_eq!(b.unread(TOKEN_B, B), ["v2"]);
    assert_eq!(b.unread(TOKEN_C, C), ["v2"], "the replacement was sent after c joined");
}

#[test]
fn a_replacement_for_a_group_that_has_gone_empty_is_refused_and_the_original_stays() {
    let b = rig();
    add(&b, "group/home", B);
    let (_, sent) = b.send(TOKEN_A, A, "group/home", "v1");
    assert!(b.host(&["remove", "group/home", B]).0);
    let (c, r) = b.post(
        TOKEN_A,
        "/replace",
        json!({"from": A, "to": "group/home", "kind": "fyi", "subject": "v2", "replaces": id_of(&sent)}),
    );
    assert_eq!(c, 400, "{r}");
    let (_, st) = b.get(TOKEN_A, &format!("/status?id={}&from={A}", id_of(&sent)));
    assert_eq!(st["state"], "unread", "the refused replacement still withdrew the original: {st}");
}

// ---- the repeat key -------------------------------------------------------------

#[test]
fn a_repeat_key_to_a_group_answers_the_first_id_whatever_the_group_is_now() {
    let b = rig();
    add(&b, "group/home", B);
    let body = json!({"from": A, "to": "group/home", "kind": "fyi", "subject": "k", "body": "b", "key": "k1"});
    let (c, first) = b.post(TOKEN_A, "/send", body.clone());
    assert_eq!((c, &first["group"], &first["key"]), (200, &json!(true), &json!(true)), "{first}");
    add(&b, "group/home", C);
    let (c, again) = b.post(TOKEN_A, "/send", body.clone());
    assert_eq!(c, 200, "{again}");
    assert_eq!((id_of(&again), &again["repeat"], &again["group"]), (id_of(&first), &json!(true), &json!(true)), "{again}");
    assert!(b.unread(TOKEN_C, C).is_empty(), "the repeat was sent to the member who joined since");
    // Even when the group has gone empty, the repeat of a stored send is still answered.
    assert!(b.host(&["remove", "group/home", B]).0 && b.host(&["remove", "group/home", C]).0);
    let (c, gone) = b.post(TOKEN_A, "/send", body);
    assert_eq!((c, id_of(&gone)), (200, id_of(&first)), "{gone}");
    // A new key to the now-empty group is refused.
    let (c, _) = b.post(TOKEN_A, "/send", json!({"from": A, "to": "group/home", "kind": "fyi", "subject": "k", "key": "k2"}));
    assert_eq!(c, 400);
}

// ---- requests ---------------------------------------------------------------------

fn join(b: &Broker, token: &str, addr: &str, entry: &str, reason: &str) -> (u16, Value) {
    b.post(token, "/list/request", json!({"addr": addr, "list": "group/home", "action": "add", "entry": entry, "reason": reason}))
}

#[test]
fn a_request_is_stored_waiting_changes_nothing_and_a_repeat_is_the_same_request() {
    let b = rig();
    add(&b, "group/home", B);
    let (c, r) = join(&b, TOKEN_C, "machine-c/inbox.0123abcd", C, "the lab needs it");
    assert_eq!(c, 200, "{r}");
    assert_eq!((r["state"].as_str(), r["duplicate"].as_bool()), (Some("waiting"), Some(false)), "{r}");
    let (c, again) = join(&b, TOKEN_C, "machine-c/inbox.0123abcd", C, "asking again");
    assert_eq!(c, 200);
    assert_eq!((&again["request"], &again["duplicate"]), (&r["request"], &json!(true)), "{again}");
    let (_, out, _) = b.host(&["list", "group/home"]);
    let lines: Vec<&str> = out.lines().map(str::trim).collect();
    assert_eq!(lines, ["group/home", B], "a request changed a group");
    let (_, out, _) = b.host(&["requests"]);
    assert!(out.contains("waiting") && out.contains("group/home add machine-c/inbox"), "{out}");
}

#[test]
fn a_request_is_bound_to_the_tokens_own_machine_in_every_binding_mode() {
    // The default binding is warn, which lets other routes through; a request is refused all the same.
    let b = rig();
    let (c, v) = join(&b, TOKEN_C, "machine-b/inbox", C, "as someone else");
    assert_eq!(c, 403, "a token asked as another machine's address: {v}");
    let (c, v) = join(&b, TOKEN_C, "machine-c/inbox", B, "for someone else's mailbox");
    assert_eq!(c, 403, "a token asked for another machine's mailbox: {v}");
    let (c, v) = join(&b, TOKEN_C, "machine-c/inbox", "machine-c/elsewhere", "for another repo");
    assert_eq!(c, 403, "a session asked for a repo that is not its own: {v}");
    let (_, out, _) = b.host(&["requests", "--all"]);
    assert!(out.contains("no requests"), "{out}");
}

#[test]
fn a_request_is_checked_strictly_and_capped() {
    let b = rig();
    for (list, entry) in [("group/home", "machine-c/in box"), ("group/ho me", C), ("group/home", "machine-c/*")] {
        let (c, v) = b.post(
            TOKEN_C,
            "/list/request",
            json!({"addr": "machine-c/inbox", "list": list, "action": "add", "entry": entry}),
        );
        assert!(c == 400 || c == 403, "{list} {entry}: {c} {v}");
    }
    // The reason is the asker's words, one line, cut short.
    let long = format!("line one\nline two\u{7} {}", "x".repeat(1000));
    let (c, _) = join(&b, TOKEN_C, "machine-c/inbox", C, &long);
    assert_eq!(c, 200);
    let conn = rusqlite::Connection::open(b.db()).unwrap();
    let reason: String = conn.query_row("SELECT reason FROM list_requests", [], |r| r.get(0)).unwrap();
    assert!(!reason.contains('\n') && !reason.contains('\u{7}') && reason.chars().count() <= 300, "{reason:?}");
    // Five wait per asker; the sixth is refused. (Distinct requests: each leaves a different group.)
    for n in 2..=5 {
        let (c, v) = b.post(
            TOKEN_C,
            "/list/request",
            json!({"addr": "machine-c/inbox", "list": format!("group/g{n}"), "action": "add", "entry": C}),
        );
        assert_eq!(c, 200, "{v}");
    }
    let (c, v) = b.post(TOKEN_C, "/list/request", json!({"addr": "machine-c/inbox", "list": "group/g6", "action": "add", "entry": C}));
    assert_eq!(c, 409, "a sixth waiting request was stored: {v}");
}

#[test]
fn a_new_request_sends_one_notice_to_the_address_the_operator_named() {
    let b = start(&["--requests-to", "machine-a/owner"]);
    b.register(TOKEN_A, "machine-a/owner");
    b.register(TOKEN_C, C);
    let (_, r) = join(&b, TOKEN_C, C, C, "let me in");
    assert_eq!(r["notified"], true, "{r}");
    join(&b, TOKEN_C, C, C, "again"); // the same request: no second notice
    let (_, log) = b.get(TOKEN_A, "/messages?addr=machine-a/owner&unread=1");
    let notes = log["messages"].as_array().unwrap();
    assert_eq!(notes.len(), 1, "{log}");
    let body = notes[0]["body"].as_str().unwrap();
    assert_eq!(notes[0]["from"], "broker/request");
    assert!(body.contains("let me in") && body.contains("own words"), "the reason is shown as the asker's: {body}");
    assert!(body.contains(&format!("group approve {} --expect \"group/home add {C}\"", r["request"])), "{body}");
    // Nothing can send as the broker's request address.
    let (c, _) = b.send(TOKEN_A, "broker/request", "machine-b/inbox", "forged");
    assert_eq!(c, 403);
}

#[test]
fn requests_need_a_broker_with_a_token_and_an_unknown_requests_to_ends_the_start() {
    let d = dir();
    let why = refuses_to_start(&d, &["--requests-to", "machine-a/*"], true);
    assert!(why.contains("--requests-to"), "{why}");
}

/// A mistyped or forgotten --db would otherwise make a new, empty database, say "added", and leave
/// the broker's own lists as they were.
#[test]
fn host_commands_refuse_a_database_file_that_is_not_there_and_make_none() {
    let dir = dir();
    let db = dir.join("not-the-brokers.db");
    for args in [
        &["add", "group/home", "machine-a/repo"][..],
        &["remove", "group/home", "machine-a/repo"],
        &["list"],
        &["requests"],
        &["approve", "1", "--expect", "group/home add machine-a/repo"],
        &["refuse", "1"],
    ] {
        let (ok, out, err) = host_in(&db, args);
        assert!(!ok, "{args:?} succeeded on a missing file: {out}");
        assert!(err.contains("no database") && err.contains("--db"), "{args:?}: {err}");
        assert!(!db.exists(), "{args:?} made a database");
    }
}
