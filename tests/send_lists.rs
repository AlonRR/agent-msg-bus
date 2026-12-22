//! Send lists (docs/broadcast-groups.md): `serve --limit-sends <machine>` holds that machine's token
//! to the recipients on its senders' lists. Over a real `serve`, the lists changed at the host while
//! it runs. The limit is by the token's machine, so it is checked with `--token-binding` at its
//! default, warn, which lets other tokens act for any address.

mod common;

use common::broker::*;
use serde_json::{json, Value};

const A: &str = "machine-a/sender";
const B: &str = "machine-b/inbox";
const ENV: &str = "machine-c/env-1";
const LIST: &str = "send/machine-c/env-1";

fn rig() -> Broker {
    let b = start(&["--limit-sends", "machine-c"]);
    b.register(TOKEN_A, A);
    b.register(TOKEN_B, B);
    b.register(TOKEN_C, ENV);
    b
}

fn add(b: &Broker, list: &str, entry: &str) {
    let (ok, out, err) = b.host(&["add", list, entry]);
    assert!(ok, "group add {list} {entry}: {out} {err}");
}

fn timer(b: &Broker, token: &str, from: &str, to: &str) -> (u16, Value) {
    b.post(token, "/timer", json!({"from": from, "to": to, "kind": "fyi", "subject": "t", "in_secs": 3600}))
}

#[test]
fn a_machine_with_no_token_or_no_tokens_at_all_ends_the_start() {
    let d = dir();
    let why = refuses_to_start(&d, &["--limit-sends", "machine-c", "--limit-sends", "machine-typo"], true);
    assert!(why.contains("machine-typo") && why.contains("no token"), "{why}");
    let why = refuses_to_start(&dir(), &["--insecure-no-auth", "--limit-sends", "machine-c"], false);
    assert!(why.contains("--limit-sends") && why.contains("--insecure-no-auth"), "{why}");
}

#[test]
fn a_limited_sender_with_no_list_reaches_nobody_not_even_under_a_made_up_name() {
    let b = rig();
    let before = b.stored();
    for from in [ENV, "machine-c/made-up", "machine-c/env-1.0123abcd"] {
        let (c, v) = b.send(TOKEN_C, from, B, "s");
        assert_eq!(c, 403, "{from}: {v}");
    }
    assert_eq!(b.stored(), before, "something was stored for a refused send");
}

/// Delivering a sender its own mail adds no way past its list: its own address is one more
/// recipient, which the list names or not.
#[test]
fn a_limited_sender_reaches_itself_only_if_its_list_says_so() {
    let b = rig();
    add(&b, LIST, B);
    let before = b.stored();
    assert_eq!(b.send(TOKEN_C, ENV, ENV, "s").0, 403);
    assert_eq!(timer(&b, TOKEN_C, ENV, ENV).0, 403);
    assert_eq!(b.stored(), before);
    assert!(b.get(TOKEN_C, &format!("/timers?addr={ENV}")).1["timers"].as_array().unwrap().is_empty());
    add(&b, LIST, ENV);
    assert_eq!(b.send(TOKEN_C, ENV, ENV, "s").0, 200);
    assert_eq!(timer(&b, TOKEN_C, ENV, ENV).0, 200);
}

#[test]
fn each_route_refuses_a_recipient_outside_the_list_and_stores_nothing() {
    let b = rig();
    add(&b, LIST, B);
    let (c, ok) = b.send(TOKEN_C, ENV, B, "first");
    assert_eq!(c, 200, "{ok}");
    let before = b.stored();
    let timers_before = b.get(TOKEN_C, &format!("/timers?addr={ENV}")).1["timers"].as_array().unwrap().len();
    // /send
    assert_eq!(b.send(TOKEN_C, ENV, A, "s").0, 403);
    // /replace: to another recipient than the list allows
    let r = b.post(
        TOKEN_C,
        "/replace",
        json!({"from": ENV, "to": A, "kind": "fyi", "subject": "r", "replaces": ok["id"]}),
    );
    assert_eq!(r.0, 403, "{}", r.1);
    // /timer
    assert_eq!(timer(&b, TOKEN_C, ENV, A).0, 403);
    assert_eq!(b.stored(), before, "a refused send stored something");
    let timers_after = b.get(TOKEN_C, &format!("/timers?addr={ENV}")).1["timers"].as_array().unwrap().len();
    assert_eq!(timers_before, timers_after, "a refused timer was held");
    // The listed recipient still works on all three.
    assert_eq!(timer(&b, TOKEN_C, ENV, B).0, 200);
    let r = b.post(TOKEN_C, "/replace", json!({"from": ENV, "to": B, "kind": "fyi", "subject": "r", "replaces": ok["id"]}));
    assert_eq!(r.0, 200, "{}", r.1);
}

#[test]
fn a_wildcard_recipient_is_refused_and_a_group_must_be_listed_by_name() {
    let b = rig();
    add(&b, LIST, B);
    add(&b, "group/home", B);
    for to in ["machine-b/*", "*/*", "group/*"] {
        assert_eq!(b.send(TOKEN_C, ENV, to, "s").0, 403, "{to}");
    }
    assert_eq!(b.send(TOKEN_C, ENV, "group/home", "s").0, 403, "a group that is not on the list was allowed");
    add(&b, LIST, "group/home");
    assert_eq!(b.send(TOKEN_C, ENV, "group/home", "s").0, 200);
    let (ok, _, _) = b.host(&["add", LIST, "machine-b/*"]);
    assert!(!ok, "a pattern went on a send list");
}

#[test]
fn a_change_at_the_host_holds_at_once_and_other_machines_are_unaffected() {
    let b = rig();
    assert_eq!(b.send(TOKEN_C, ENV, B, "s").0, 403);
    add(&b, LIST, B);
    assert_eq!(b.send(TOKEN_C, ENV, B, "s").0, 200);
    assert!(b.host(&["remove", LIST, B]).0);
    assert_eq!(b.send(TOKEN_C, ENV, B, "s").0, 403);
    // Machine a is not limited: no list, and it sends to anyone, wildcards included.
    assert_eq!(b.send(TOKEN_A, A, "machine-c/*", "s").0, 200);
    assert_eq!(b.send(TOKEN_B, B, A, "s").0, 200);
}

#[test]
fn the_limit_holds_by_the_tokens_machine_even_when_binding_is_warn() {
    let b = rig();
    b.register(TOKEN_B, "machine-b/other");
    add(&b, "send/machine-b/other", A); // another machine's list: it is not the limited token's
    // Warn lets a token act for another machine's address; a limited token is held to its own.
    let before = b.stored();
    for from in ["machine-b/other", A] {
        let (c, v) = b.send(TOKEN_C, from, A, "s");
        assert_eq!(c, 403, "a limited token sent as {from}: {v}");
    }
    assert_eq!(timer(&b, TOKEN_C, "machine-b/other", A).0, 403);
    // The receipt route: a receipt goes to a message's sender; acking another machine's mailbox is refused.
    let (c, _) = b.post(TOKEN_C, "/ack", json!({"addr": B, "up_to_id": "20990101T000000000-000000001"}));
    assert_eq!(c, 403);
    assert_eq!(b.stored(), before);
    // And an unlimited token cannot send AS a limited machine's sender to get round its list.
    let (c, v) = b.send(TOKEN_A, ENV, B, "s");
    assert_eq!(c, 403, "{v}");
}

#[test]
fn a_limited_token_reads_only_its_own_machines_mail_and_sees_only_its_recipients_in_peers() {
    let b = rig();
    add(&b, LIST, B);
    b.register(TOKEN_C, "machine-c/other");
    let (c, _) = b.get(TOKEN_C, &format!("/messages?addr={B}"));
    assert_eq!(c, 403, "a limited token read another machine's mailbox");
    let (_, peers) = b.get(TOKEN_C, "/peers?all=1");
    let mut seen: Vec<&str> = peers["known"].as_array().unwrap().iter().map(|p| p["addr"].as_str().unwrap()).collect();
    seen.sort();
    assert_eq!(seen, ["machine-b/inbox", "machine-c/env-1", "machine-c/other"], "{peers}");
    // Another machine's token still sees everyone.
    let (_, all) = b.get(TOKEN_A, "/peers?all=1");
    assert!(all["known"].as_array().unwrap().iter().any(|p| p["addr"] == ENV));
}

fn ask(b: &Broker, addr: &str, list: &str, entry: &str) -> (u16, Value) {
    b.post(TOKEN_C, "/list/request", json!({"addr": addr, "list": list, "action": "add", "entry": entry, "reason": "I need it"}))
}

#[test]
fn a_sender_asks_only_for_itself_and_at_most_five_requests_wait() {
    let b = rig();
    let (c, v) = ask(&b, ENV, LIST, B);
    assert_eq!(c, 200, "{v}");
    assert_eq!(v["state"], "waiting");
    assert_eq!(b.send(TOKEN_C, ENV, B, "s").0, 403, "a request changed a list");
    // Another sender's list, or a token of another machine, is refused whatever the binding mode.
    assert_eq!(ask(&b, "machine-c/env-2", LIST, B).0, 403, "asked as another sender about env-1's list");
    assert_eq!(ask(&b, ENV, "send/machine-c/env-2", B).0, 403, "asked for another sender's list");
    assert_eq!(ask(&b, ENV, LIST, "machine-b/*").0, 400, "a pattern was requested");
    for n in 2..=5 {
        assert_eq!(ask(&b, ENV, LIST, &format!("machine-b/r{n}")).0, 200);
    }
    let (c, v) = ask(&b, ENV, LIST, "machine-b/r6");
    assert_eq!(c, 409, "a sixth waiting request was stored: {v}");
    let (_, out, _) = b.host(&["requests"]);
    assert_eq!(out.matches("waiting").count(), 5, "{out}");
}

/// The relay of a limited machine shows each sender what it may send to, so it needs one sender's
/// list, not `/peers`, which has the recipients of all of them together.
#[test]
fn a_token_reads_the_list_of_one_sender_of_its_own_machine_only() {
    let b = rig();
    let empty = json!({"addr": ENV, "limited": true, "entries": []});
    assert_eq!(b.get(TOKEN_C, &format!("/list?addr={ENV}")), (200, empty), "no list reads as an empty one");
    add(&b, LIST, B);
    add(&b, LIST, "group/home");
    add(&b, "send/machine-c/env-2", A);
    let want = json!({"addr": ENV, "limited": true, "entries": ["group/home", B]});
    assert_eq!(b.get(TOKEN_C, &format!("/list?addr={ENV}")), (200, want), "seen at once, this sender's only");

    // Another machine's sender is refused both ways, though this broker's binding is at warn.
    assert_eq!(b.get(TOKEN_A, &format!("/list?addr={ENV}")).0, 403);
    assert_eq!(b.get(TOKEN_C, &format!("/list?addr={A}")).0, 403);
    assert_eq!(b.get("not-a-token", &format!("/list?addr={ENV}")).0, 401);

    // A machine that is not limited says so: there an empty list does not mean "nobody".
    let free = json!({"addr": A, "limited": false, "entries": []});
    assert_eq!(b.get(TOKEN_A, &format!("/list?addr={A}")), (200, free));
    for bad in ["/list", "/list?addr=", "/list?addr=machine-c/*", "/list?addr=machine-c"] {
        assert_eq!(b.get(TOKEN_C, bad).0, 400, "{bad}");
    }
}

// ---- a limited sender may answer whoever wrote to it ---------------------------------------------

/// A send from ENV to `to` that names `re` in reply_to; `key` is a repeat key, or "".
fn answer(b: &Broker, to: &str, re: &str, subject: &str, key: &str) -> (u16, Value) {
    let mut v = json!({"from": ENV, "to": to, "kind": "fyi", "subject": subject, "body": "b", "reply_to": re});
    if !key.is_empty() {
        v["key"] = key.into();
    }
    b.post(TOKEN_C, "/send", v)
}

fn id_of(sent: (u16, Value)) -> String {
    assert_eq!(sent.0, 200, "{}", sent.1);
    sent.1["id"].as_str().unwrap().to_string()
}

#[test]
fn a_limited_sender_may_answer_the_mailbox_that_wrote_to_it_and_nobody_else() {
    let b = rig();
    let m = id_of(b.send(TOKEN_B, B, ENV, "question"));
    id_of(answer(&b, B, &m, "answer", ""));
    assert_eq!(b.unread(TOKEN_B, B), ["answer"]);

    let before = b.stored();
    for (to, re, why) in [
        (A, m.as_str(), "another mailbox than the one that wrote"),
        ("machine-b/*", &m, "a pattern that covers it"),
        ("group/home", &m, "a group"),
        (B, "", "no reply_to"),
        (B, "20990101T000000000-000000001", "a message that does not exist"),
    ] {
        assert_eq!(answer(&b, to, re, "s", "").0, 403, "{why}");
    }
    // A message from B that went to someone else gives ENV nothing, and the reason does not say it exists.
    let elsewhere = id_of(b.send(TOKEN_B, B, A, "for a"));
    let (c, told) = answer(&b, B, &elsewhere, "s", "");
    let (_, unknown) = answer(&b, B, "20990101T000000000-000000001", "s", "");
    assert_eq!((c, &told), (403, &unknown));
    // Another sender of the same machine did not receive it either.
    let (c, _) = b.post(TOKEN_C, "/send", json!({"from": "machine-c/env-2", "to": B, "subject": "s", "body": "b", "reply_to": m}));
    assert_eq!(c, 403);
    // Only /send: a replacement and a timer have no reply right.
    let mine = answer(&b, B, &m, "second", "");
    let (c, _) = b.post(TOKEN_C, "/replace", json!({"from": ENV, "to": B, "kind": "fyi", "subject": "r", "reply_to": m, "replaces": id_of(mine)}));
    assert_eq!(c, 403);
    let (c, _) = b.post(TOKEN_C, "/timer", json!({"from": ENV, "to": B, "kind": "fyi", "subject": "t", "reply_to": m, "in_secs": 3600}));
    assert_eq!(c, 403);
    assert_eq!(b.stored(), before + 2, "the message to A and the second answer, nothing refused");
}

#[test]
fn a_broadcast_that_reached_it_may_be_answered_and_a_withdrawn_or_broker_message_may_not() {
    let b = rig();
    add(&b, "group/home", ENV);
    let by_group = id_of(b.send(TOKEN_B, B, "group/home", "to the group"));
    let by_pattern = id_of(b.send(TOKEN_A, A, "machine-c/*", "to all"));
    id_of(answer(&b, B, &by_group, "s", ""));
    id_of(answer(&b, A, &by_pattern, "s", ""));

    let taken_back = id_of(b.send(TOKEN_B, B, ENV, "oops"));
    assert_eq!(b.post(TOKEN_B, "/withdraw", json!({"id": taken_back, "from": B})).0, 200);
    assert_eq!(answer(&b, B, &taken_back, "s", "").0, 403);

    // The broker's own mail is no address to answer.
    b.post(TOKEN_C, "/list/request", json!({"addr": ENV, "list": LIST, "action": "add", "entry": B, "reason": "r"}));
    assert!(b.host(&["refuse", "1"]).0);
    let verdict = (0..100)
        .find_map(|_| {
            let (_, v) = b.get(TOKEN_C, &format!("/messages?addr={ENV}&limit=100"));
            let found = v["messages"].as_array().unwrap().iter().find(|m| m["from"] == "broker/request").cloned();
            if found.is_none() {
                std::thread::sleep(std::time::Duration::from_millis(50)); // the broker answers on its one-second tick
            }
            found
        })
        .expect("the answer to the request");
    assert_eq!(answer(&b, "broker/request", verdict["id"].as_str().unwrap(), "s", "").0, 403);
}

#[test]
fn five_answers_a_message_and_a_repeat_with_its_key_is_not_a_new_one() {
    let b = rig();
    let m = id_of(b.send(TOKEN_B, B, ENV, "question"));
    let mut last = String::new();
    for n in 1..=5 {
        last = id_of(answer(&b, B, &m, &format!("a{n}"), &format!("k{n}")));
    }
    let (c, v) = answer(&b, B, &m, "a6", "k6");
    assert!(c == 403 && v["error"].as_str().unwrap().contains('5'), "{c} {v}");
    let (c, v) = answer(&b, B, &m, "a5", "k5");
    assert_eq!((c, v["id"].as_str(), v["repeat"].as_bool()), (200, Some(last.as_str()), Some(true)), "{v}");
    // Taking an answer back does not give it back to the count.
    assert_eq!(b.post(TOKEN_C, "/withdraw", json!({"id": last, "from": ENV})).0, 200);
    assert_eq!(answer(&b, B, &m, "a6", "").0, 403);
    // Another message from B has its own five, and a listed recipient needs no message at all.
    let again = id_of(b.send(TOKEN_B, B, ENV, "another"));
    id_of(answer(&b, B, &again, "s", ""));
    add(&b, LIST, B);
    id_of(answer(&b, B, &m, "a6", ""));
}

#[test]
fn answers_sent_at_the_same_moment_are_five_at_most() {
    let b = rig();
    let m = id_of(b.send(TOKEN_B, B, ENV, "question"));
    let ok = std::thread::scope(|s| {
        let all: Vec<_> = (0..20).map(|n| { let (b, m) = (&b, &m); s.spawn(move || answer(b, B, m, &format!("a{n}"), "").0) }).collect();
        all.into_iter().filter_map(|h| h.join().ok()).filter(|c| *c == 200).count()
    });
    assert_eq!(ok, 5);
    assert_eq!(b.unread(TOKEN_B, B).len(), 5);
}

#[test]
fn a_message_may_be_answered_for_seven_days() {
    let b = rig();
    let m = id_of(b.send(TOKEN_B, B, ENV, "question"));
    let age = |d: time::Duration| {
        let ts = agent_msg_bus::store::ts_of(time::OffsetDateTime::now_utc() - d);
        let db = rusqlite::Connection::open(b.db()).unwrap();
        assert_eq!(db.execute("UPDATE messages SET ts = ?1 WHERE id = ?2", rusqlite::params![ts, m]).unwrap(), 1);
    };
    age(time::Duration::days(7) - time::Duration::minutes(5));
    id_of(answer(&b, B, &m, "in time", ""));
    age(time::Duration::days(7) + time::Duration::minutes(5));
    let (c, v) = answer(&b, B, &m, "late", "");
    assert!(c == 403 && v["error"].as_str().unwrap().contains("7 days"), "{c} {v}");
}
