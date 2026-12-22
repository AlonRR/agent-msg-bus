//! Approving and refusing a request (docs/broadcast-groups.md, D103 (d)): host commands on the
//! database file, `group approve <id> --expect "<list> <action> <entry>"` and `group refuse <id>`.
//! No route on the network approves.

mod common;

use common::broker::*;
use serde_json::json;

const B: &str = "machine-b/inbox";
const C: &str = "machine-c/inbox";
const ENV: &str = "machine-c/env-1";

fn rig() -> Broker {
    let b = start(&["--limit-sends", "machine-c"]);
    b.register(TOKEN_B, B);
    b.register(TOKEN_C, C);
    b
}

/// Files a request and returns its id.
fn request(b: &Broker, addr: &str, list: &str, action: &str, entry: &str) -> i64 {
    let (c, v) = b.post(
        TOKEN_C,
        "/list/request",
        json!({"addr": addr, "list": list, "action": action, "entry": entry, "reason": "because"}),
    );
    assert_eq!(c, 200, "{v}");
    v["request"].as_i64().unwrap()
}

fn members(b: &Broker, list: &str) -> String {
    b.host(&["list", list]).1
}

#[test]
fn approving_applies_the_change_and_marks_the_request_in_one_step() {
    let b = rig();
    // Asked by a session of the mailbox that is added: the broker posts "request approved" to the
    // asker on its next one-second tick, before or after the broadcast below, so the inbox this
    // test reads must not be the asker's.
    let id = request(&b, "machine-c/inbox.0123abcd", "group/home", "add", C);
    assert!(!members(&b, "group/home").contains(C), "a request changed a group");
    let (ok, out, err) = b.host(&["approve", &id.to_string(), "--expect", &format!("group/home add {C}")]);
    assert!(ok, "{out} {err}");
    assert!(members(&b, "group/home").contains(C));
    let (_, all, _) = b.host(&["requests", "--all"]);
    assert!(all.contains("approved"), "{all}");
    // The running broker sees it at once: the member now receives a broadcast.
    b.register(TOKEN_B, B);
    let (c, v) = b.send(TOKEN_B, B, "group/home", "hi");
    assert_eq!(c, 200, "{v}");
    assert_eq!(b.unread(TOKEN_C, C), ["hi"]);
}

#[test]
fn a_remove_request_takes_the_entry_off_when_approved() {
    let b = rig();
    assert!(b.host(&["add", "group/home", C]).0);
    let id = request(&b, C, "group/home", "remove", C);
    assert!(b.host(&["approve", &id.to_string(), "--expect", &format!("group/home remove {C}")]).0);
    assert!(!members(&b, "group/home").contains(C));
}

#[test]
fn a_send_list_request_is_approved_the_same_way_and_the_sender_may_then_send() {
    let b = rig();
    assert_eq!(b.send(TOKEN_C, ENV, B, "s").0, 403);
    let id = request(&b, ENV, "send/machine-c/env-1", "add", B);
    assert_eq!(b.send(TOKEN_C, ENV, B, "s").0, 403, "a request is not an approval");
    let line = format!("send/machine-c/env-1 add {B}");
    assert!(b.host(&["approve", &id.to_string(), "--expect", &line]).0);
    assert_eq!(b.send(TOKEN_C, ENV, B, "s").0, 200);
}

#[test]
fn a_mismatch_fails_changes_nothing_and_prints_what_the_request_says() {
    let b = rig();
    let id = request(&b, C, "group/home", "add", C);
    let (ok, out, err) = b.host(&["approve", &id.to_string(), "--expect", "group/home add machine-b/inbox"]);
    assert!(!ok, "{out}");
    assert!(err.contains(&format!("group/home add {C}")), "the real request is named: {err}");
    assert!(members(&b, "group/home").contains("no entries"), "a mismatched approval changed the group");
    let (_, waiting, _) = b.host(&["requests"]);
    assert!(waiting.contains("waiting"), "{waiting}");
}

#[test]
fn approve_needs_expect_and_an_unknown_or_decided_request_fails() {
    let b = rig();
    let id = request(&b, C, "group/home", "add", C);
    let (ok, _, err) = b.host(&["approve", &id.to_string()]);
    assert!(!ok && err.contains("--expect"), "{err}");
    let (ok, _, err) = b.host(&["approve", "999", "--expect", "group/home add x/y"]);
    assert!(!ok && err.contains("999"), "{err}");
    assert!(b.host(&["refuse", &id.to_string()]).0);
    let (ok, _, err) = b.host(&["approve", &id.to_string(), "--expect", &format!("group/home add {C}")]);
    assert!(!ok && err.contains("refused already"), "{err}");
    let (ok, _, _) = b.host(&["refuse", &id.to_string()]);
    assert!(!ok, "a decided request was refused again");
    assert!(members(&b, "group/home").contains("no entries"), "a refused request changed the group");
}

#[test]
fn no_route_on_the_network_approves_or_refuses() {
    let b = rig();
    let id = request(&b, C, "group/home", "add", C);
    for (path, body) in [
        ("/list/approve", json!({"id": id, "expect": format!("group/home add {C}")})),
        ("/group/approve", json!({"id": id})),
        ("/list/refuse", json!({"id": id})),
        ("/list/request", json!({"addr": C, "list": "group/home", "action": "approve", "entry": C})),
        ("/list/request", json!({"addr": C, "list": "group/home", "action": "add", "entry": C, "state": "approved", "id": id})),
    ] {
        for token in [TOKEN_B, TOKEN_C] {
            let (c, _) = b.post(token, path, body.clone());
            assert!(c != 500, "{path}: {c}");
        }
    }
    assert!(members(&b, "group/home").contains("no entries"), "a route approved a request");
    let (_, out, _) = b.host(&["requests"]);
    assert!(out.contains("waiting"), "{out}");
}

/// A confirmation hook outside this repo reads the command line, so both spellings are pinned: each
/// is read as --expect, refused when it differs from the request, and approved when it is the same.
#[test]
fn expect_may_be_written_with_an_equals_sign() {
    let b = rig();
    let id = request(&b, C, "group/home", "add", C).to_string();
    let (ok, _, err) = b.host(&["approve", &id, "--expect=group/home add machine-a/other"]);
    assert!(!ok && err.contains("nothing was changed"), "{err}");
    assert!(!members(&b, "group/home").contains(C));
    let (ok, out, err) = b.host(&["approve", &format!("--expect=group/home add {C}"), &id]);
    assert!(ok, "{out} {err}");
    assert!(members(&b, "group/home").contains(C));
}
